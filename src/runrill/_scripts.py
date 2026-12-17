"""同槽事务。所有键由调用方显式传入，修改前检查键类型和租约。"""

INIT = """
local cfg = redis.call('GET', KEYS[1])
if cfg and cfg ~= ARGV[1] then return 0 end
if not cfg then redis.call('SET', KEYS[1], ARGV[1]) end
return 1
"""

COMMON = """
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
local function record(reason)
    local data = {attempt=tonumber(field('attempt')), fence=tonumber(field('fence')),
        started=tonumber(field('started')), finished=now, reason=reason}
    redis.call('RPUSH', history, cjson.encode(data))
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
local function terminal(id, status, result, ttl)
    local mid = field('mid')
    if field('status') == 'running' then
        record(status == 'succeeded' and status or result)
    end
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
    return field('status') == 'running' and field('mid') == ARGV[2]
        and field('gen') == ARGV[3] and field('owner') == ARGV[4]
        and field('token') == ARGV[5] and field('fence') == ARGV[6]
        and tonumber(field('until')) > now
end
"""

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
if field('mid') ~= mid or field('gen') ~= gen then ack(mid) return nil end
if field('status') == 'running' then
    redis.call('ZADD', leases, field('until'), id)
    return nil
end
if field('status') ~= 'queued' then return nil end
if broken(id) then
    terminal(id, 'failed', 'invalid_index', ARGV[7])
    return nil
end
local fence = tonumber(field('fence'))
local attempt = tonumber(field('attempt'))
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
local retries = tonumber(field('retries') or '0')
if field('cancel') then
    terminal(id, 'cancelled', 'cancelled', ttl)
elseif status == 'failed' and (result == 'handler_error' or result == 'timeout')
        and retries < tonumber(ARGV[10] or '0') then
    local delay = math.min(86400000, tonumber(ARGV[11]) * 2 ^ retries)
    local due = now + delay
    local gen = tonumber(field('gen')) + 1
    record(result)
    redis.call('ZADD', scheduled, due, id)
    redis.call('ZREM', leases, id)
    redis.call('HSET', job, 'status', 'retry_wait', 'due', due,
        'gen', gen, 'retries', retries + 1)
    redis.call('HDEL', job, 'mid', 'owner', 'token', 'until')
    ack(ARGV[2])
else
    terminal(id, status, result, ttl)
end
return 1
"""
)

RECOVER = (
    COMMON
    + """
local id, ttl = unpack(ARGV)
if field('status') ~= 'running' then
    redis.call('ZREM', leases, id)
    return 0
end
local expires = tonumber(field('until'))
local lost = tonumber(field('lost'))
local gen = tonumber(field('gen'))
local mid = field('mid')
if not expires or not lost or not gen or not mid or not string.match(mid, '^%d+%-%d+$') then
    return redis.error_reply('BADRECORD invalid lease fields')
end
if expires > now then
    redis.call('ZADD', leases, field('until'), id)
    return 0
end
if field('cancel') then
    terminal(id, 'cancelled', 'cancelled', ttl)
elseif broken(id) then
    terminal(id, 'failed', 'invalid_index', ttl)
elseif lost >= 3 then
    terminal(id, 'failed', 'lease_expired', ttl)
else
    record('lease_expired')
    queue(id, gen + 1)
    redis.call('HINCRBY', job, 'lost', 1)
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
if field('status') ~= 'scheduled' and field('status') ~= 'retry_wait' then
    redis.call('ZREM', scheduled, id)
    return 0
end
local due = tonumber(field('due'))
local gen = field('gen')
if not due or not gen or not string.match(gen, '^%d+$')
        or string.len(gen) > 10 or tonumber(gen) == 0 then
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
if not state then return -1 end
if field('v') ~= '1' then return -2 end
if state == 'running' then
    redis.call('HSET',job,'cancel',1)
elseif state == 'scheduled' or state == 'queued' or state == 'retry_wait' then
    terminal(ARGV[1], 'cancelled', 'cancelled', ARGV[2])
else
    return 0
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

REQUEUE = """
local stream, job = unpack(KEYS)
local id, mid, gen, owner, idle = unpack(ARGV)
local entries = redis.call('XPENDING', stream, 'workers', mid, mid, 1)
local entry = entries[1]
if not entry or (owner ~= '' and entry[2] ~= owner) or entry[3] < tonumber(idle) then
    return 0
end
local current = redis.call('HMGET', job, 'status', 'mid', 'gen')
if current[2] == mid then
    if current[1] ~= 'queued' or current[3] ~= gen then return 0 end
    local replacement = redis.call('XADD', stream, '*', 'id', id, 'gen', gen)
    redis.call('HSET', job, 'mid', replacement)
end
redis.call('XACK', stream, 'workers', mid)
redis.call('XDEL', stream, mid)
return 1
"""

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
local function prune_dead(index)
    local expired = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, 128)
    if #expired > 0 then redis.call('ZREM', index, unpack(expired)) end
end
"""

MAINTAIN = (
    SERVER_TIME
    + CONSUMER_CLEANUP
    + PRUNE_DEAD
    + """
local ready, leases, scheduled, dlq, retired = unpack(KEYS)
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
local valid_dlq = zset(dlq)
if valid_dlq then prune_dead(dlq) end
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
prune_dead(KEYS[1])
return redis.call('ZREVRANGEBYSCORE', KEYS[1], '+inf', '(' .. now, 'LIMIT', ARGV[1],ARGV[2])
"""
)
