-- All keys belong to the same standalone Redis database.
local op, activity, version = ARGV[1], ARGV[2], ARGV[3]
local prefix = 'voucherx:'
local server = string.match(redis.call('INFO', 'server'), 'run_id:([0-9a-f]+)')
if not server then
    return 'UNTRUSTED'
end
local active = prefix .. 'active-claims:' .. server
local ledger = prefix .. 'reservation-ledger:' .. server
local directory = prefix .. 'versions-with-holds:' .. server
local pointer = prefix .. 'activity:' .. activity .. ':current'
local function typeIs(key, expected)
    local kind = redis.call('TYPE', key).ok
    return kind == expected or kind == 'none'
end
local function keys(id, v)
    local base = prefix .. 'activity:' .. id .. ':' .. v
    return base, base .. ':holders', base .. ':due', base .. ':claimed'
end
local function globalValid()
    if not typeIs(ledger, 'hash') or not typeIs(active, 'hash') or not typeIs(directory, 'set') then
        return false
    end
    local e, count = unpack(redis.call('HMGET', ledger, 'server', 'count'))
    return e == server and tonumber(count) == redis.call('HLEN', active)
end
local function versionState(id, v)
    local meta, holders, due, claimed = keys(id, v)
    if not typeIs(meta, 'hash') or not typeIs(holders, 'hash')
            or not typeIs(due, 'zset') or not typeIs(claimed, 'set') then
        return 'UNTRUSTED'
    end
    local e, state, quota, startAt, endAt, count, claimedCount =
        unpack(redis.call('HMGET', meta, 'server', 'state', 'quota', 'start', 'end', 'count', 'claimed-count'))
    if not state and redis.call('EXISTS', meta, holders, due, claimed) == 0 then
        return 'ABSENT'
    end
    if e ~= server or not globalValid()
            or (state ~= 'READY' and state ~= 'ENABLED' and state ~= 'PAUSED')
            or not quota or not string.match(quota, '^%d+$')
            or #quota > 19 or (#quota == 19 and quota > '9223372036854775807')
            or (#quota > 1 and string.sub(quota, 1, 1) == '0')
            or not startAt or not endAt or #startAt ~= 26 or #endAt ~= 26 or startAt >= endAt
            or tonumber(claimedCount) ~= redis.call('SCARD', claimed)
            or tonumber(count) ~= redis.call('HLEN', holders) or tonumber(count) ~= redis.call('ZCARD', due)
            or (redis.call('SISMEMBER', directory, id .. ':' .. v) == 1) ~= (tonumber(count) > 0) then
        return 'UNTRUSTED'
    end
    return state
end
if op == 'server' then
    return server or 'UNTRUSTED'
end
if not server or not typeIs(pointer, 'string') then
    return 'UNTRUSTED'
end
local current = redis.call('GET', pointer)
-- Bind the request to the MySQL authorization on the Redis instance that actually executes it.
if (op == 'find' or op == 'reserve') and server ~= ARGV[6] then
    return 'UNTRUSTED'
end
if not version then
    return 'ABSENT'
end
local meta, holders, due, claimed = keys(activity, version)
local state = versionState(activity, version)
if op == 'prepare' then
    if server ~= ARGV[4] or (current and current ~= version) then
        return 'UNTRUSTED'
    end
    if state ~= 'ABSENT' then
        return state
    end
    if current or not typeIs(ledger, 'hash') or not typeIs(active, 'hash') or not typeIs(directory, 'set') then
        return 'UNTRUSTED'
    end
    if redis.call('EXISTS', ledger, active, directory) == 0 then
        redis.call('HSET', ledger, 'server', server, 'count', 0)
    elseif not globalValid() then
        return 'UNTRUSTED'
    end
    redis.call('HSET', meta, 'server', server, 'state', 'READY', 'quota', ARGV[5],
        'start', ARGV[6], 'end', ARGV[7], 'count', 0, 'claimed-count', 0)
    redis.call('SET', pointer, version)
    return 'READY'
end
if current ~= version then
    if not current and state == 'ABSENT' then
        return 'ABSENT'
    end
    return 'UNTRUSTED'
end
if op == 'state' then
    return state == 'ABSENT' and 'UNTRUSTED' or state
end
if op == 'pause' then
    if state == 'READY' or state == 'ENABLED' then
        redis.call('HSET', meta, 'state', 'PAUSED')
        return 'PAUSED'
    end
    return state
end
if state == 'ABSENT' or state == 'UNTRUSTED' then
    return 'UNTRUSTED'
end
if op == 'enable' then
    if state == 'READY' and server == ARGV[4] then
        redis.call('HSET', meta, 'state', 'ENABLED')
        return 'ENABLED'
    end
    return state
end
local user, request = ARGV[4], ARGV[5]
local tuple = activity .. ':' .. version .. ':' .. user
local member = user .. ':' .. request
local mapped = redis.call('HGET', active, request)
local owner = redis.call('HGET', holders, user)
if mapped then
    local a, v, u = string.match(mapped, '^([0-9]+):([0-9]+):([0-9]+)$')
    if not a then
        return 'UNTRUSTED'
    end
    local _, otherHolders, otherDue = keys(a, v)
    local otherState = versionState(a, v)
    if otherState == 'ABSENT' or otherState == 'UNTRUSTED'
            or redis.call('HGET', otherHolders, u) ~= request
            or not redis.call('ZSCORE', otherDue, u .. ':' .. request) then
        return 'UNTRUSTED'
    end
    if mapped ~= tuple then
        if op == 'settle' then
            return 'NOT_FOUND'
        end
        if a == activity and u == user then
            return 'UNTRUSTED'
        end
        return 'REQUEST_CONFLICT'
    end
elseif owner == request then
    return 'UNTRUSTED'
end
if owner and (redis.call('HGET', active, owner) ~= tuple or not redis.call('ZSCORE', due, user .. ':' .. owner)) then
    return 'UNTRUSTED'
end
if op == 'find' then
    return mapped and ('HELD:' .. version) or 'NOT_FOUND'
end
if op == 'settle' then
    if not mapped then
        return 'NOT_FOUND'
    end
    local action = ARGV[6]
    if action == 'SOLD_OUT' then
        redis.call('HSET', meta, 'state', 'PAUSED')
        return 'SETTLED'
    end
    if action ~= 'GRANTED' then
        local quota = redis.call('HGET', meta, 'quota')
        if quota == '9223372036854775807' then
            return 'UNTRUSTED'
        end
        redis.call('HINCRBY', meta, 'quota', 1)
    end
    if action == 'ALREADY_CLAIMED' or (action == 'GRANTED' and ARGV[7] < redis.call('HGET', meta, 'end')) then
        if redis.call('SADD', claimed, user) == 1 then
            redis.call('HINCRBY', meta, 'claimed-count', 1)
        end
    end
    redis.call('HDEL', holders, user)
    redis.call('HDEL', active, request)
    redis.call('ZREM', due, member)
    redis.call('HINCRBY', ledger, 'count', -1)
    if redis.call('HINCRBY', meta, 'count', -1) == 0 then
        redis.call('SREM', directory, activity .. ':' .. version)
    end
    return 'SETTLED'
end
local arrived = ARGV[7]
if arrived < redis.call('HGET', meta, 'start') or arrived >= redis.call('HGET', meta, 'end') then
    return 'OUTSIDE_CLAIM_WINDOW'
end
if state ~= 'ENABLED' then
    return 'PAUSED'
end
if redis.call('SISMEMBER', claimed, user) == 1 then
    return 'ALREADY_CLAIMED'
end
if mapped then
    return 'HELD:' .. version
end
if owner then
    return 'OTHER:' .. owner
end
if ARGV[8] ~= 'true' then
    return 'OVERLOADED'
end
if redis.call('HGET', meta, 'quota') == '0' then
    return 'NO_QUOTA_AVAILABLE'
end
local rate, capacity, delay = tonumber(ARGV[9]), tonumber(ARGV[10]), tonumber(ARGV[11])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local credit, previous = unpack(redis.call('HMGET', ledger, 'credit', 'last'))
if (credit and not tonumber(credit)) or (previous and not tonumber(previous)) or (not credit) ~= (not previous) then
    return 'UNTRUSTED'
end
previous = tonumber(previous) or now
local effectiveNow = math.max(previous, now)
-- Bound replenishment arithmetic and keep fractional tokens as integer thousandths.
credit = math.min(capacity * 1000, (tonumber(credit) or capacity * 1000)
    + math.min(effectiveNow - previous, math.ceil(capacity * 1000 / rate)) * rate)
if credit < 1000 then
    return 'OVERLOADED'
end
redis.call('HINCRBY', meta, 'quota', -1)
redis.call('HSET', holders, user, request)
redis.call('HSET', active, request, tuple)
redis.call('HINCRBY', meta, 'count', 1)
redis.call('HINCRBY', ledger, 'count', 1)
redis.call('HSET', ledger, 'credit', credit - 1000, 'last', effectiveNow)
redis.call('ZADD', due, now + delay, member)
redis.call('SADD', directory, activity .. ':' .. version)
return 'NEW:' .. version
