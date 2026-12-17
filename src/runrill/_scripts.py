"""同槽事务。所有键由调用方显式传入，修改前检查键类型和租约。"""

INIT = """
local cfg = redis.call('GET', KEYS[1])
if cfg and cfg ~= ARGV[1] then return 0 end
if not cfg then redis.call('SET', KEYS[1], ARGV[1]) end
return 1
"""

DECIMAL = """
local MAX_INTEGER = 9007199254740991
local MAX_GENERATION = 9999999999
local function decimal(value, minimum, maximum)
    if not value or #value > 16 or not string.match(value, '^%d+$')
            or (#value > 1 and string.sub(value, 1, 1) == '0') then return nil end
    local number = tonumber(value)
    if number >= minimum and number <= maximum then return number end
end
"""

MESSAGE_LINK = (
    DECIMAL
    + """
local function terminal_state(state)
    return state == 'succeeded' or state == 'failed' or state == 'cancelled'
end
local function sid_part(value)
    return (#value == 1 or string.sub(value, 1, 1) ~= '0')
        and (#value < 20 or (#value == 20 and value <= '18446744073709551615'))
end
local function stream_message(stream, mid, id, gen)
    if not mid or not decimal(gen, 1, MAX_GENERATION) then return nil end
    local ms, seq = string.match(mid, '^(%d+)%-(%d+)$')
    if not ms or not sid_part(ms) or not sid_part(seq) then return nil end
    local rows = redis.call('XRANGE', stream, mid, mid, 'COUNT', 1)
    if #rows == 0 then return false end
    local fields = rows[1][2]
    local job_id, generation = false, false
    for i = 1, #fields, 2 do
        if fields[i] == 'id' then
            if job_id then return nil end
            job_id = fields[i + 1]
        elseif fields[i] == 'gen' then
            if generation then return nil end
            generation = fields[i + 1]
        end
    end
    if job_id == id and generation == gen then return true end
end
local function stale_message(stream, job, id, mid, gen, state, current_mid, current_gen)
    local message = stream_message(stream, mid, id, gen)
    if message ~= true then return message end
    if terminal_state(state) or (not state and redis.call('EXISTS', job) == 0) then
        return true
    end
    if (state == 'queued' or state == 'running') and current_mid ~= mid
            and stream_message(stream, current_mid, id, current_gen) then
        return true
    end
end
"""
)

COMMON = (
    MESSAGE_LINK
    + """
local ready, job, leases, scheduled, dlq, history, idem, events = unpack(KEYS)
local types = {'stream', 'hash', 'zset', 'zset', 'zset', 'list', 'string', 'stream'}
for i, kind in ipairs(types) do
    local actual = redis.call('TYPE', KEYS[i]).ok
    if actual ~= 'none' and actual ~= kind then
        return redis.error_reply('WRONGTYPE queue key')
    end
end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local function field(name) return redis.call('HGET', job, name) end
local function ack(mid)
    redis.call('XACK', ready, 'workers', mid)
    redis.call('XDEL', ready, mid)
end
local function history_entry(reason)
    local attempt = decimal(field('attempt'), 1, MAX_INTEGER)
    local fence = decimal(field('fence'), 1, MAX_INTEGER)
    local started = decimal(field('started'), 1, MAX_INTEGER)
    if not attempt or not fence or not started then return nil end
    return cjson.encode({attempt=attempt, fence=fence, started=started, finished=now, reason=reason})
end
local function record(entry)
    redis.call('RPUSH', history, entry)
    redis.call('LTRIM', history, -100, -1)
end
local function queue(id, gen)
    local mid = redis.call('XADD', ready, '*', 'id', id, 'gen', gen)
    redis.call('HSET', job, 'status', 'queued', 'mid', mid, 'gen', gen)
end
local function linked(id)
    local value = redis.call('GET', idem)
    return field('idem') == idem and value and string.sub(value, 65) == id
end
local function broken(id)
    return field('idem') ~= '' and not linked(id)
end
local function terminal(id, status, result, ttl, mid, entry)
    if entry then record(entry) end
    redis.call('HSET', job, 'status', status, 'result', result, 'finished', now)
    redis.call('HDEL', job, 'owner', 'token', 'until')
    redis.call('ZREM', leases, id)
    redis.call('ZREM', scheduled, id)
    if status == 'failed' then redis.call('ZADD', dlq, now + ttl, id) end
    for _,key in ipairs({job, history, events}) do redis.call('PEXPIRE', key, ttl) end
    if linked(id) then
        redis.call('PEXPIRE', idem, ttl)
    end
    if mid then ack(mid) end
end
local function owns()
    local proof = redis.call('HMGET', job, 'status', 'mid', 'gen', 'owner', 'token', 'fence', 'until')
    if proof[1] ~= 'running' or proof[2] ~= ARGV[2] or proof[3] ~= ARGV[3]
            or proof[4] ~= ARGV[4] or proof[5] ~= ARGV[5] or proof[6] ~= ARGV[6] then
        return false
    end
    local expires = decimal(proof[7], 1, MAX_INTEGER)
    return expires and expires > now
end
"""
)

ENQUEUE = (
    COMMON
    + """
local id, body, fingerprint, limit, parent = unpack(ARGV)
if fingerprint ~= '' then
    local previous = redis.call('GET', idem)
    if previous then
        if string.sub(previous, 1, 64) ~= fingerprint then return 'conflict' end
        return string.sub(previous, 65)
    end
end
if redis.call('EXISTS', job) == 1 then return id end
if redis.call('XLEN', ready) + redis.call('ZCARD', scheduled) >= tonumber(limit) then
    return 'full'
end
local due = tonumber(ARGV[6]) + now * tonumber(ARGV[7])
if due > now then
    redis.call('ZADD', scheduled, due, id)
    redis.call('HSET', job, 'status', 'scheduled', 'gen', 1, 'due', due)
else
    queue(id, 1)
end
redis.call('HSET', job, 'v', 1, 'body', body, 'created', now, 'parent', parent,
    'attempt', 0, 'fence', 0, 'lost', 0, 'idem', fingerprint ~= '' and idem or '')
if fingerprint ~= '' then redis.call('SET', idem, fingerprint .. id) end
return id
"""
)

CLAIM = (
    COMMON
    + """
local id, mid, gen, owner, token, lease = unpack(ARGV)
local current = redis.call('HMGET', job, 'status', 'mid', 'gen')
local state, current_mid, current_gen = unpack(current)
if (state ~= 'queued' and state ~= 'running') or current_mid ~= mid or current_gen ~= gen then
    local stale = stale_message(ready, job, id, mid, gen, state, current_mid, current_gen)
    if stale == nil then return redis.error_reply('BADRECORD invalid message reference') end
    if stale then ack(mid) end
    return nil
end
if not decimal(gen, 1, MAX_GENERATION) then
    return redis.error_reply('BADRECORD invalid message generation')
end
if state == 'running' then
    local expires = decimal(field('until'), 1, MAX_INTEGER)
    if not expires then return redis.error_reply('BADRECORD invalid lease fields') end
    redis.call('ZADD', leases, expires, id)
    return nil
end
if broken(id) then
    if not stream_message(ready, mid, id, gen) then
        return redis.error_reply('BADRECORD invalid message reference')
    end
    terminal(id, 'failed', 'invalid_index', ARGV[7], mid)
    return nil
end
local fence = decimal(field('fence'), 0, MAX_INTEGER - 1)
local attempt = decimal(field('attempt'), 0, MAX_INTEGER - 1)
if not fence or not attempt then return redis.error_reply('BADRECORD invalid attempt fields') end
fence = fence + 1
attempt = attempt + 1
redis.call('HDEL', job, 'progress')
redis.call('HSET', job, 'status', 'running', 'owner', owner, 'token', token,
    'started', now, 'until', now + lease, 'attempt', attempt, 'fence', fence)
redis.call('ZADD', leases, now + lease, id)
return {field('v'), field('body'), fence, attempt}
"""
)

HEARTBEAT = (
    COMMON
    + """
if not owns() then return 0 end
local expires = now + ARGV[7]
redis.call('ZADD', leases, expires, ARGV[1])
redis.call('HSET', job, 'until', expires)
return field('cancel') and 2 or 1
"""
)

FINISH = (
    COMMON
    + """
if not owns() then return 0 end
local id, status, result, ttl = ARGV[1], ARGV[7], ARGV[8], ARGV[9]
local mid, gen = ARGV[2], ARGV[3]
if not stream_message(ready, mid, id, gen) then
    return redis.error_reply('BADRECORD invalid message reference')
end
local retries = decimal(field('retries') or '0', 0, 50)
if not retries then return redis.error_reply('BADRECORD invalid retry fields') end
if field('cancel') then status, result = 'cancelled', 'cancelled' end
local entry = history_entry(status == 'succeeded' and status or result)
if not entry then return redis.error_reply('BADRECORD invalid history fields') end
if status == 'failed' and (result == 'handler_error' or result == 'timeout')
        and retries < tonumber(ARGV[10] or '0') then
    local delay = math.min(86400000, tonumber(ARGV[11]) * 2 ^ retries)
    local due = now + delay
    local next_gen = tonumber(gen) + 1
    if next_gen > MAX_GENERATION then return redis.error_reply('BADRECORD invalid generation') end
    record(entry)
    redis.call('ZADD', scheduled, due, id)
    redis.call('ZREM', leases, id)
    redis.call('HSET', job, 'status', 'retry_wait', 'due', due,
        'gen', next_gen, 'retries', retries + 1)
    redis.call('HDEL', job, 'mid', 'owner', 'token', 'until')
    ack(mid)
else
    terminal(id, status, result, ttl, mid, entry)
end
return 1
"""
)

RECOVER = (
    COMMON
    + """
local id, ttl = unpack(ARGV)
local fields = redis.call('HMGET', job, 'status', 'until', 'lost', 'gen', 'mid')
local state, expires_value, lost_value, generation, mid = unpack(fields)
if state ~= 'running' then
    if state == 'queued' or state == 'scheduled' or state == 'retry_wait' or terminal_state(state) then
        redis.call('ZREM', leases, id)
        return 0
    end
    return redis.error_reply('BADRECORD invalid lease state')
end
local expires = decimal(expires_value, 1, MAX_INTEGER)
local lost = decimal(lost_value, 0, 3)
local gen = decimal(generation, 1, MAX_GENERATION)
if not expires or not lost or not gen then
    return redis.error_reply('BADRECORD invalid lease fields')
end
if not stream_message(ready, mid, id, generation) then
    return redis.error_reply('BADRECORD invalid message reference')
end
if expires > now then
    redis.call('ZADD', leases, expires, id)
    return 0
end
local status, reason = 'failed', 'lease_expired'
if field('cancel') then
    status, reason = 'cancelled', 'cancelled'
elseif broken(id) then
    reason = 'invalid_index'
end
local entry = history_entry(reason)
if not entry then return redis.error_reply('BADRECORD invalid history fields') end
if status == 'cancelled' or reason == 'invalid_index' or lost == 3 then
    terminal(id, status, reason, ttl, mid, entry)
else
    if gen == MAX_GENERATION then return redis.error_reply('BADRECORD invalid generation') end
    record(entry)
    queue(id, gen + 1)
    redis.call('HSET', job, 'lost', lost + 1)
    redis.call('HDEL', job, 'owner', 'token', 'until')
    redis.call('ZREM', leases, id)
    ack(mid)
end
return 1
"""
)

PROMOTE = (
    COMMON
    + """
local id = ARGV[1]
local fields = redis.call('HMGET', job, 'status', 'due', 'gen')
local state, due_value, gen = unpack(fields)
if state ~= 'scheduled' and state ~= 'retry_wait' then
    if state == 'queued' or state == 'running' or terminal_state(state) then
        redis.call('ZREM', scheduled, id)
        return 0
    end
    return redis.error_reply('BADRECORD invalid schedule state')
end
local due = decimal(due_value, 1, MAX_INTEGER)
if not due or not decimal(gen, 1, MAX_GENERATION) then
    return redis.error_reply('BADRECORD invalid schedule fields')
end
if due > now then
    redis.call('ZADD', scheduled, due, id)
    return 0
end
queue(id, gen)
redis.call('ZREM', scheduled, id)
return 1
"""
)

CANCEL = (
    COMMON
    + """
local state = field('status')
if not state and redis.call('EXISTS', job) == 0 then return -1 end
if field('v') ~= '1' then return -2 end
if state == 'running' then
    redis.call('HSET',job,'cancel',1)
elseif state == 'queued' then
    local mid, gen = field('mid'), field('gen')
    if not stream_message(ready, mid, ARGV[1], gen) then
        return redis.error_reply('BADRECORD invalid message reference')
    end
    terminal(ARGV[1], 'cancelled', 'cancelled', ARGV[2], mid)
elseif state == 'scheduled' or state == 'retry_wait' then
    if field('mid') then return redis.error_reply('BADRECORD invalid message reference') end
    terminal(ARGV[1], 'cancelled', 'cancelled', ARGV[2])
elseif terminal_state(state) then
    return 0
else
    return redis.error_reply('BADRECORD invalid cancellation state')
end
return 1
"""
)

PROGRESS = (
    COMMON
    + """
if not owns() or field('cancel') then return 0 end
local revision = tonumber(field('revision') or '0') + 1
redis.call('XADD', events, 'MAXLEN', 100, revision .. '-0', 'data', ARGV[7])
redis.call('HSET', job, 'revision', revision, 'progress', ARGV[7])
return revision
"""
)

QUARANTINE = """
if #redis.call('XPENDING', KEYS[1], 'workers', ARGV[1], ARGV[1], 1) == 0 then return 0 end
redis.call('XADD', KEYS[2], 'MAXLEN', 100, '*', 'mid', ARGV[1], 'reason', 'bad_message')
redis.call('XACK', KEYS[1], 'workers', ARGV[1])
return redis.call('XDEL', KEYS[1], ARGV[1])
"""

REQUEUE = (
    MESSAGE_LINK
    + """
local stream, job, leases = unpack(KEYS)
local id, mid, gen, owner, idle = unpack(ARGV)
local entries = redis.call('XPENDING', stream, 'workers', mid, mid, 1)
local entry = entries[1]
if not entry or (owner ~= '' and entry[2] ~= owner) or entry[3] < tonumber(idle) then
    return 0
end
local current = redis.call('HMGET', job, 'status', 'mid', 'gen')
local state, current_mid, current_gen = unpack(current)
if (state ~= 'queued' and state ~= 'running') or current_mid ~= mid or current_gen ~= gen then
    local stale = stale_message(stream, job, id, mid, gen, state, current_mid, current_gen)
    if stale == nil then return redis.error_reply('BADRECORD invalid message reference') end
    if not stale then return 0 end
else
    if not stream_message(stream, mid, id, gen) then
        return redis.error_reply('BADRECORD invalid message reference')
    end
    if state == 'running' then
        if owner == '' then
            local expires = decimal(redis.call('HGET', job, 'until'), 1, MAX_INTEGER)
            if not expires then return redis.error_reply('BADRECORD invalid lease fields') end
            redis.call('ZADD', leases, 'NX', expires, id)
        end
        return 0
    end
    local replacement = redis.call('XADD', stream, '*', 'id', id, 'gen', gen)
    redis.call('HSET', job, 'mid', replacement)
end
redis.call('XACK', stream, 'workers', mid)
redis.call('XDEL', stream, mid)
return 1
"""
)

SERVER_TIME = """
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
"""

CONSUMER_CLEANUP = """
local function retire(stream, owner)
    if #redis.call('XPENDING', stream, 'workers', '-', '+', 1, owner) ~= 0 then
        return false
    end
    redis.call('XGROUP', 'DELCONSUMER', stream, 'workers', owner)
    return true
end
"""

RETIRE = (
    SERVER_TIME
    + CONSUMER_CLEANUP
    + """
local stream, retired = unpack(KEYS)
local owner = ARGV[1]
if not retire(stream, owner) then redis.call('ZADD', retired, now, owner) end
"""
)

PRUNE_DEAD = """
local function prune_dead(index, now)
    local expired = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, 128)
    if #expired > 0 then redis.call('ZREM', index, unpack(expired)) end
end
"""

MAINTAIN = (
    CONSUMER_CLEANUP
    + PRUNE_DEAD
    + """
local ready, leases, scheduled, dlq, retired = unpack(KEYS)
local now
local function zset(key)
    local kind = redis.call('TYPE', key).ok
    return kind == 'none' or kind == 'zset'
end
local function due(key, offset)
    if not zset(key) then return false end
    return redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', offset, ARGV[5])
end
local start = ARGV[3] == '0-0' and '-' or '(' .. ARGV[3]
local rows = redis.call('XPENDING', ready, 'workers', start, '+', ARGV[5])
local next_id = #rows == tonumber(ARGV[5]) and rows[#rows][1] or '0-0'
local pending = {}
for _, row in ipairs(rows) do
    if row[3] >= tonumber(ARGV[4]) then
        local entries = redis.call('XRANGE', ready, row[1], row[1], 'COUNT', 1)
        if #entries > 0 then
            table.insert(pending, entries[1])
        else
            redis.call('XACK', ready, 'workers', row[1])
        end
    end
end
-- 分区索引为空时仍须检查 PEL，以接回消费者已读未领取的消息。
if redis.call('EXISTS', leases, scheduled, dlq, retired) == 0 then
    return {{}, {}, next_id, pending, true, true}
end
local t = redis.call('TIME')
now = t[1] * 1000 + math.floor(t[2] / 1000)
local valid_dlq = zset(dlq)
if valid_dlq then prune_dead(dlq, now) end
local valid_retired = zset(retired)
if valid_retired then
    for _, owner in ipairs(redis.call('ZRANGEBYSCORE', retired, '-inf', now, 'LIMIT', 0, 8)) do
        if retire(ready, owner) then
            redis.call('ZREM', retired, owner)
        else
            redis.call('ZADD', retired, now + 100, owner)
        end
    end
end
return {due(leases, ARGV[1]), due(scheduled, ARGV[2]), next_id, pending,
    valid_dlq, valid_retired}
"""
)

DEAD = (
    SERVER_TIME
    + PRUNE_DEAD
    + """
prune_dead(KEYS[1], now)
return redis.call('ZREVRANGEBYSCORE', KEYS[1], '+inf', '(' .. now, 'LIMIT', ARGV[1],ARGV[2])
"""
)
