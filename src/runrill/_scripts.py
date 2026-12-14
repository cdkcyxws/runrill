"""同槽事务。所有键由调用方显式传入，写入前先检查可能出现的类型冲突。"""

INIT = """
local cfg = redis.call('GET', KEYS[1])
if cfg and cfg ~= ARGV[1] then return 0 end
if not cfg then redis.call('SET', KEYS[1], ARGV[1]) end
return 1
"""

COMMON = """
local ready, job = KEYS[1], KEYS[2]
for i, kind in ipairs({'stream', 'hash'}) do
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
"""

ENQUEUE = (
    COMMON
    + """
if redis.call('EXISTS', job) == 1 then return ARGV[1] end
local mid = redis.call('XADD', ready, '*', 'id', ARGV[1], 'gen', 1)
redis.call('HSET', job, 'v', 1, 'status', 'queued', 'body', ARGV[2],
    'mid', mid, 'gen', 1, 'created', now)
return ARGV[1]
"""
)

CLAIM = (
    COMMON
    + """
local mid, gen, owner, token = unpack(ARGV)
if field('mid') ~= mid or field('gen') ~= gen then ack(mid) return nil end
if field('status') ~= 'queued' then return nil end
redis.call('HSET', job, 'status', 'running', 'owner', owner, 'token', token)
return {field('v'), field('body')}
"""
)

FINISH = (
    COMMON
    + """
local mid, gen, owner, token, status, result, ttl = unpack(ARGV)
if field('status') ~= 'running' or field('owner') ~= owner or field('token') ~= token
   or field('mid') ~= mid or field('gen') ~= gen then return 0 end
redis.call('HSET', job, 'status', status, 'result', result, 'finished', now)
redis.call('PEXPIRE', job, ttl)
ack(mid)
return 1
"""
)
