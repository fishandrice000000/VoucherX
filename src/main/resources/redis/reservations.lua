-- All keys belong to the same standalone Redis database.
local op, session, version = ARGV[1], ARGV[2], ARGV[3]
local prefix = 'bethere:'
local server = string.match(redis.call('INFO', 'server'), 'run_id:([0-9a-f]+)')
if not server then
    return 'UNTRUSTED'
end
local active = prefix .. 'active-purchases:' .. server
local ledger = prefix .. 'reservation-ledger:' .. server
local directory = prefix .. 'versions-with-holds:' .. server
local function typeIs(key, expected)
    local kind = redis.call('TYPE', key).ok
    return kind == expected or kind == 'none'
end
local function positiveLong(value)
    return value and string.match(value, '^[1-9]%d*$')
        and (#value < 19 or (#value == 19 and value <= '9223372036854775807'))
end
local function older(left, right)
    return #left < #right or (#left == #right and left < right)
end
local function keys(id, v)
    local base = prefix .. 'session:' .. id .. ':' .. v
    return base, base .. ':holders', base .. ':due', base .. ':ordered', base .. ':arrivals', base .. ':mq-confirmed'
end
-- A filter is trusted only on the Redis process that built and published it.
-- The two bitmap keys share a fixed size so eviction cannot masquerade as an empty filter.
local filterBase = prefix .. 'purchase-filter:'
local bitmap, staging = filterBase .. 'bits', filterBase .. 'building'
local published, lease = filterBase .. 'ready', filterBase .. 'owner'
local bitCount = 16777216
local function fullBitmap(key)
    return redis.call('TYPE', key)['ok'] == 'string' and redis.call('STRLEN', key) == bitCount / 8
end
local function readyFilter()
    return typeIs(published, 'string') and redis.call('GET', published) == server and fullBitmap(bitmap)
end
-- 旧版目录丢失后，在途消息可能晚于主库扫描才到达。禁止凭阴性发放第二个占用。
local function recovering()
    return typeIs(published, 'string') and redis.call('GET', published) == 'recovering:' .. server
end
local function bloom(key, request, add)
    local hash = redis.sha1hex(request)
    local first = tonumber(string.sub(hash, 1, 6), 16)
    local step = 2 * tonumber(string.sub(hash, 7, 12), 16) + 1
    for i = 0, 5 do
        local offset = (first + i * step) % bitCount
        if add then
            redis.call('SETBIT', key, offset, 1)
        elseif redis.call('GETBIT', key, offset) == 0 then
            return false
        end
    end
    return true
end
local function globalValid()
    if not typeIs(ledger, 'hash') or not typeIs(active, 'hash') or not typeIs(directory, 'set') then
        return false
    end
    local e, count = unpack(redis.call('HMGET', ledger, 'server', 'count'))
    return e == server and count == tostring(redis.call('HLEN', active))
end
-- A pending read is scoped to this Redis process. A restarted instance can never
-- serve or publish a snapshot restored from an earlier process.
local function pendingKey(request)
    return prefix .. 'pending:' .. server .. ':' .. request
end
if op == 'index-block' then
    if server ~= ARGV[2] then return 'UNTRUSTED' end
    redis.call('DEL', lease)
    redis.call('SET', published, 'recovering:' .. server)
    return 'STOPPED'
end
if (op == 'pending-get' or op == 'index-probe') and not readyFilter() then
    return recovering() and 'RECOVERING' or 'BUILD'
end
if op == 'pending-get' then
    local request, user = ARGV[2], ARGV[3]
    if not bloom(bitmap, request, false) then return 'NO' end
    local key = pendingKey(request)
    local cached = redis.call('GET', key)
    if cached then
        local buyer, id = string.match(cached, '^P:(%d+):(%d+)$')
        if buyer == user and positiveLong(id) then return 'HIT:' .. id end
    else
        -- Only in-flight requests can benefit. The hold alone never answers GET.
        local held = redis.call('HGET', active, request)
        if held and string.match(held, ':(%d+)$') == user then
            redis.call('SET', key, ARGV[4], 'PX', ARGV[5])
            return 'FILL'
        end
    end
    return 'MISS'
end
if op == 'pending-fill' then
    local key = pendingKey(ARGV[2])
    if redis.call('GET', key) ~= ARGV[3] then return 'SKIP' end
    -- Preserve the original deadline even if the MySQL read took a long time.
    redis.call('SET', key, 'P:' .. ARGV[4] .. ':' .. ARGV[5], 'KEEPTTL')
    return 'OK'
end
if op == 'pending-evict' then
    redis.call('DEL', pendingKey(ARGV[2]))
    return 'OK'
end
if op == 'settle' then
    -- The caller already observed a committed terminal state, even on redelivery.
    redis.call('DEL', pendingKey(ARGV[5]))
end
if op == 'index-probe' then
    local base = prefix .. 'session:' .. ARGV[2]
    local v = session ~= '0' and typeIs(base .. ':current', 'string') and redis.call('GET', base .. ':current')
    local route = ''
    if v and positiveLong(v) then
        local meta = base .. ':' .. v
        if typeIs(meta, 'hash') and redis.call('HGET', meta, 'route-server') == server then
            local state = redis.call('HGET', meta, 'state')
            if state == 'ENABLED' or state == 'PAUSED' then route = v .. '|' .. state end
        end
    end
    return (bloom(bitmap, ARGV[3], false) and 'MAYBE' or 'NO') .. '|' .. server .. '|' .. route
end
if op == 'index-begin' then
    if readyFilter() or recovering() then return 'READY' end
    if not redis.call('SET', lease, ARGV[2], 'NX', 'PX', ARGV[3]) then return 'WAIT' end
    redis.call('DEL', published, staging)
    redis.call('SETBIT', staging, bitCount - 1, 0)
    return server
end
if op == 'index-active' or op == 'index-add' or op == 'index-publish' then
    if server ~= ARGV[3] or redis.call('GET', lease) ~= ARGV[2] or not fullBitmap(staging) then
        return 'LOST'
    end
    if (op == 'index-active' or op == 'index-publish')
            and redis.call('EXISTS', ledger, active, directory) > 0 and not globalValid() then
        return 'LOST'
    end
    -- The owner supplies its configured lease length on each page. Publishing releases it immediately.
    if op ~= 'index-publish' then redis.call('PEXPIRE', lease, ARGV[4]) end
    if op == 'index-active' then
        local page = redis.call('HSCAN', active, ARGV[5], 'COUNT', ARGV[6])
        for i = 1, #page[2], 2 do bloom(staging, page[2][i], true) end
        return page[1]
    elseif op == 'index-add' then
        for i = 5, #ARGV do bloom(staging, ARGV[i], true) end
    else
        redis.call('RENAME', staging, bitmap)
        redis.call('SET', published, ARGV[4] == 'RECOVERING' and ('recovering:' .. server) or server)
        redis.call('DEL', lease)
    end
    return 'OK'
end
-- A rate change settles elapsed time at the previous rate before switching the clock.
local function refill(capacity, rate, credit, previous, now)
    local effectiveNow = math.max(previous or now, now)
    local elapsed = effectiveNow - (previous or now)
    return math.min(capacity * 1000, (credit or capacity * 1000)
        + math.min(elapsed, math.ceil(capacity * 1000 / rate)) * rate), effectiveNow
end
local function nowMillis()
    local time = redis.call('TIME')
    return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end
local function bucketState()
    local round, rate, credit, previous = unpack(redis.call('HMGET', ledger,
        'rate-round', 'rate', 'credit', 'last'))
    if (not round) ~= (not rate) or (round and (not positiveLong(round) or not positiveLong(rate)
            or #rate > 10 or tonumber(rate) > 2147483647))
            or (not credit) ~= (not previous)
            or (credit and (not string.match(credit, '^%d+$') or #credit > 13 or not positiveLong(previous)
                or #previous > 15)) then
        return false
    end
    return true, round, tonumber(rate), tonumber(credit), tonumber(previous)
end
if op == 'rate-current' or op == 'rate-apply' then
    if redis.call('EXISTS', ledger, active, directory) == 0 then
        return op == 'rate-current' and 'ABSENT' or 'UNTRUSTED'
    end
    if not globalValid() then
        return 'UNTRUSTED'
    end
    local valid, round, rate, credit, previous = bucketState()
    if not valid then
        return 'UNTRUSTED'
    end
    if op == 'rate-current' then
        return round and round .. ':' .. rate or 'ABSENT'
    end
    local targetRound, targetRate, capacity, configuredRate = ARGV[2], ARGV[3], tonumber(ARGV[4]), tonumber(ARGV[5])
    if round and not older(round, targetRound) then
        return round .. ':' .. rate .. ':retained:' .. (credit or '-') .. ':' .. (previous or '-')
    end
    if credit then
        credit, previous = refill(capacity, rate or configuredRate, credit, previous, nowMillis())
        redis.call('HSET', ledger, 'credit', credit, 'last', previous)
    end
    redis.call('HSET', ledger, 'rate-round', targetRound, 'rate', targetRate)
    return targetRound .. ':' .. targetRate .. (round and ':changed:' or ':initialized:')
        .. (credit or '-') .. ':' .. (previous or '-')
end
local function requestId(value)
    return #value == 36 and string.match(value,
        '^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$')
end
local function validMember(id, v, member)
    local user, request = string.match(member, '^([1-9][0-9]*):([0-9a-f%-]+)$')
    if not positiveLong(user) or not requestId(request) then
        return false
    end
    local _, owners = keys(id, v)
    return redis.call('HGET', owners, user) == request
        and redis.call('HGET', active, request) == id .. ':' .. v .. ':' .. user
end
-- 在途量按尚未结清的原占用计数。
if op == 'hold-count' then
    if redis.call('EXISTS', ledger, active, directory) == 0 then return '0' end
    if not globalValid() then return 'UNTRUSTED' end
    return tostring(redis.call('HLEN', active))
end
-- 确认和读取都按当前实例的全局号反查原版本。查不到占用时绝不重新建键。
if op == 'mq-evidence' or op == 'mq-confirm' then
    local request, user = ARGV[2], ARGV[3]
    local tuple = redis.call('HGET', active, request)
    if not tuple then return recovering() and 'UNTRUSTED' or 'ABSENT' end
    local id, v, owner = string.match(tuple, '^(%d+):(%d+):(%d+)$')
    if owner ~= user then return 'ABSENT' end
    if ARGV[4] ~= '' and (id ~= ARGV[4] or v ~= ARGV[5] or server ~= ARGV[6]) then return 'ABSENT' end
    local base, holders, due, _, arrivals, confirmed = keys(id, v)
    if not globalValid() or redis.call('HGET', base, 'server') ~= server
            or redis.call('HGET', holders, user) ~= request or redis.call('HEXISTS', arrivals, request) == 0
            or not redis.call('ZSCORE', due, user .. ':' .. request) then return 'UNTRUSTED' end
    if op == 'mq-confirm' and redis.call('HSETNX', confirmed, request, nowMillis()) == 1 then
        -- 首次确认替换读者令牌。重复确认不得延长旧快照的有效期。
        redis.call('SET', pendingKey(request), 'P:' .. user .. ':' .. id, 'PX', ARGV[7])
    end
    if redis.call('HEXISTS', confirmed, request) == 1 then return 'CONFIRMED:' .. id end
    return 'HELD'
end
local function versionState(id, v)
    local meta, holders, due, ordered = keys(id, v)
    if not typeIs(meta, 'hash') or not typeIs(holders, 'hash')
            or not typeIs(due, 'zset') or not typeIs(ordered, 'hash') then
        return 'UNTRUSTED'
    end
    local e, state, quota, startAt, endAt, count, orderedCount =
        unpack(redis.call('HMGET', meta, 'server', 'state', 'quota', 'start', 'end', 'count', 'ordered-count'))
    if not state and redis.call('EXISTS', meta, holders, due, ordered) == 0 then
        return 'ABSENT'
    end
    local revision = redis.call('HGET', meta, 'hold-revision')
    if e ~= server or not globalValid()
            or (revision and revision ~= '0' and (not positiveLong(revision) or revision == '9223372036854775807'))
            or (state ~= 'READY' and state ~= 'ENABLED' and state ~= 'PAUSED')
            or not quota or not string.match(quota, '^%d+$')
            or #quota > 19 or (#quota == 19 and quota > '9223372036854775807')
            or (#quota > 1 and string.sub(quota, 1, 1) == '0')
            or not startAt or not endAt or #startAt ~= 26 or #endAt ~= 26 or startAt >= endAt
            or orderedCount ~= tostring(redis.call('HLEN', ordered))
            or count ~= tostring(redis.call('HLEN', holders)) or count ~= tostring(redis.call('ZCARD', due))
            or (state == 'READY' and count ~= '0')
            or (redis.call('SISMEMBER', directory, id .. ':' .. v) == 1) ~= (tonumber(count) > 0) then
        return 'UNTRUSTED'
    end
    return state
end
if op == 'server' then
    return server or 'UNTRUSTED'
end
local sessionKey = prefix .. 'session:' .. session
local pointer = sessionKey .. ':current'
local floorKey = sessionKey .. ':min-version'
local clearedKey = sessionKey .. ':cleared-before'
local stoppedKey = sessionKey .. ':stopped-through:' .. server
if op == 'stop' then
    if server ~= ARGV[4] then return 'UNTRUSTED' end
    local stopped = redis.call('GET', stoppedKey)
    if not stopped or older(stopped, version) then redis.call('SET', stoppedKey, version) end
    local meta = keys(session, version)
    if typeIs(meta, 'hash') then
        local state = redis.call('HGET', meta, 'state')
        if state == 'READY' or state == 'ENABLED' then redis.call('HSET', meta, 'state', 'PAUSED') end
    end
    return 'STOPPED'
end
local function stoppedVersion()
    local stopped = redis.call('GET', stoppedKey)
    return stopped and not older(stopped, version)
end
if not typeIs(pointer, 'string') or not typeIs(floorKey, 'string') then
    return 'UNTRUSTED'
end
local current = redis.call('GET', pointer)
local floor = redis.call('GET', floorKey)
if (current and not positiveLong(current)) or (floor and not positiveLong(floor)) then
    return 'UNTRUSTED'
end
-- Bind the request to the MySQL authorization on the Redis instance that actually executes it.
if (op == 'find' or op == 'reserve') and server ~= ARGV[6] then
    return 'UNTRUSTED'
end
if not version then
    return 'ABSENT'
end
if op == 'directory' then
    if not typeIs(directory, 'set') then
        return 'UNTRUSTED'
    end
    local page = redis.call('SSCAN', directory, ARGV[4], 'COUNT', ARGV[5])
    return page[1] .. '|' .. table.concat(page[2], '|')
end
if op == 'fence' then
    if server ~= ARGV[4] or (floor and older(version, floor)) or (current and older(version, current)) then
        return 'UNTRUSTED'
    end
    redis.call('SET', floorKey, version)
    return 'FENCED'
end
if op == 'cleanup' then
    if server ~= ARGV[4] or floor ~= version or not typeIs(clearedKey, 'string')
            or (redis.call('EXISTS', ledger, active, directory) > 0 and not globalValid()) then
        return 'UNTRUSTED'
    end
    if redis.call('GET', clearedKey) == version then
        return 'DONE|0'
    end
    local kind, cursor = string.match(ARGV[5], '^([HS]):(%d+)$')
    local batch, malformed = ARGV[6], 0
    if kind == 'H' then
        local page = redis.call('HSCAN', active, cursor, 'COUNT', batch)
        for i = 1, #page[2], 2 do
            local request, tuple = page[2][i], page[2][i + 1]
            local a, v, u = string.match(tuple, '^(%d+):(%d+):(%d+)$')
            if not positiveLong(a) or not positiveLong(v) or not positiveLong(u) or not requestId(request) then
                malformed = malformed + 1
            elseif a == session and older(v, version) and redis.call('HGET', active, request) == tuple then
                if redis.call('HDEL', active, request) == 1 then
                    redis.call('HINCRBY', ledger, 'count', -1)
                end
            end
        end
        local next = page[1] == '0' and 'S:0' or ('H:' .. page[1])
        return next .. '|' .. malformed
    end
    if kind ~= 'S' then
        return 'UNTRUSTED'
    end
    local page = redis.call('SSCAN', directory, cursor, 'COUNT', batch)
    for _, entry in ipairs(page[2]) do
        local a, v = string.match(entry, '^(%d+):(%d+)$')
        if not positiveLong(a) or not positiveLong(v) then
            malformed = malformed + 1
        elseif a == session and older(v, version) then
            redis.call('UNLINK', keys(session, v))
            redis.call('SREM', directory, entry)
        end
    end
    if current and older(current, version) then
        redis.call('UNLINK', keys(session, current))
    end
    if page[1] == '0' then
        redis.call('SET', clearedKey, version)
        return 'DONE|' .. malformed
    end
    return 'S:' .. page[1] .. '|' .. malformed
end
if floor and older(version, floor) then
    if op == 'due' or op == 'settle' or op == 'postpone' then
        return 'ABSENT'
    end
    return 'UNTRUSTED'
end
local meta, holders, due, ordered, arrivals, confirmed = keys(session, version)
local function originalArrival(request)
    if not typeIs(arrivals, 'hash') then return nil end
    local stamp = redis.call('HGET', arrivals, request)
    if stamp and #stamp == 26 and string.match(stamp, '^%d+$')
            and stamp >= redis.call('HGET', meta, 'start') and stamp < redis.call('HGET', meta, 'end') then
        return stamp
    end
end
local state = versionState(session, version)
if op == 'due' then
    if state == 'ABSENT' and redis.call('SISMEMBER', directory, session .. ':' .. version) == 0 then
        return 'ABSENT'
    end
    if current ~= version or (state ~= 'ENABLED' and state ~= 'PAUSED') then
        return 'UNTRUSTED'
    end
    local members = redis.call('ZRANGEBYSCORE', due, '-inf', ARGV[4], 'LIMIT', 0, ARGV[5])
    for i, member in ipairs(members) do
        if not validMember(session, version, member) then
            return 'UNTRUSTED'
        end
        local request = string.match(member, ':(.+)$')
        members[i] = member .. ':' .. (originalArrival(request) or '?')
    end
    return server .. '|' .. table.concat(members, '|')
end
if op == 'prepare' then
    if server ~= ARGV[4] or (current and older(version, current))
            or (version ~= '1' and (floor ~= version or redis.call('GET', clearedKey) ~= version)) then
        return 'UNTRUSTED'
    end
    if state ~= 'ABSENT' then
        return current == version and state or 'UNTRUSTED'
    end
    if current == version or not typeIs(ledger, 'hash') or not typeIs(active, 'hash') or not typeIs(directory, 'set') then
        return 'UNTRUSTED'
    end
    if redis.call('EXISTS', ledger, active, directory) == 0 then
        redis.call('HSET', ledger, 'server', server, 'count', 0, 'rate-round', '1', 'rate', ARGV[8])
    elseif not globalValid() then
        return 'UNTRUSTED'
    end
    redis.call('HSET', meta, 'server', server, 'state', 'READY', 'quota', ARGV[5],
        'start', ARGV[6], 'end', ARGV[7], 'count', 0, 'ordered-count', 0)
    redis.call('SET', pointer, version)
    return 'READY'
end
if current ~= version then
    if state == 'ABSENT' and (not current or older(current, version)) then
        return 'ABSENT'
    end
    if op == 'settle' or op == 'postpone' then
        return 'NOT_FOUND'
    end
    return 'UNTRUSTED'
end
-- 换版排清后分批写回仍占资格的原号。同版若已启用，迟到的准备不得更改在线标记。
if op == 'seed-orders' then
    if server ~= ARGV[4] or stoppedVersion() then return 'UNTRUSTED' end
    if state == 'ENABLED' then return 'ENABLED' end
    if state ~= 'READY' then return 'UNTRUSTED' end
    for i=5,#ARGV,2 do
        if redis.call('HSETNX', ordered, ARGV[i], ARGV[i+1]) == 1 then
            redis.call('HINCRBY', meta, 'ordered-count', 1)
        end
    end
    return 'READY'
end
-- 归还事务在 OPEN 阶段持场次锁取得本版，准备快照一定早于本次归还。
-- 结果未知时重放原号。返回名额与清除仍指向它的账号标记在一个脚本内提交。
if op == 'credit-return' then
    if server ~= ARGV[4] or state ~= 'ENABLED' or stoppedVersion() then return 'UNTRUSTED' end
    local buyer, original = ARGV[5], ARGV[6]
    if redis.call('HEXISTS',meta,'returned:' .. original) == 1 then return 'APPLIED' end
    if redis.call('HEXISTS',active,original) == 1 then return 'WAIT' end
    if redis.call('HGET',meta,'quota') == '9223372036854775807' then return 'UNTRUSTED' end
    if redis.call('HGET',ordered,buyer) == original then
        redis.call('HDEL',ordered,buyer)
        redis.call('HINCRBY',meta,'ordered-count',-1)
    end
    redis.call('HINCRBY',meta,'quota',1)
    redis.call('HSET',meta,'returned:' .. original,1)
    return 'APPLIED'
end
if op == 'cache-route' then
    if server == ARGV[4] and state == ARGV[5] and (state == 'ENABLED' or state == 'PAUSED') then
        redis.call('HSET', meta, 'route-server', server)
        return 'OK'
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
if op == 'check-ready' or op == 'enable' then
    if stoppedVersion() then return 'PAUSED' end
    if server ~= ARGV[4] then
        return 'UNTRUSTED'
    end
    if state ~= 'READY' then
        return state
    end
    local quota, startAt, endAt = unpack(redis.call('HMGET', meta, 'quota', 'start', 'end'))
    if quota ~= ARGV[5] or startAt ~= ARGV[6] or endAt ~= ARGV[7] then
        return 'UNTRUSTED'
    end
    if op == 'enable' then
        redis.call('HSET', meta, 'state', 'ENABLED')
        return 'ENABLED'
    end
    return 'READY'
end
if op == 'paused-holds' then
    if server ~= ARGV[4] or state ~= 'PAUSED' then return 'UNTRUSTED' end
    local page = redis.call('HSCAN', holders, ARGV[5], 'COUNT', ARGV[6])
    local result = {page[1]}
    for i = 1, #page[2], 2 do
        local member = page[2][i] .. ':' .. page[2][i + 1]
        if not validMember(session, version, member) or not redis.call('ZSCORE', due, member) then
            return 'UNTRUSTED'
        end
        if not originalArrival(page[2][i + 1]) then return 'UNTRUSTED' end
        table.insert(result, member)
    end
    return table.concat(result, '|')
end
if op == 'zero' then
    if server ~= ARGV[4] or state ~= 'ENABLED' then
        return 'UNTRUSTED'
    end
    if redis.call('HGET', meta, 'quota') ~= '0' then
        return 'RETRY'
    end
    local redisTime = redis.call('TIME')
    local millis = tonumber(redisTime[1]) * 1000 + math.floor(tonumber(redisTime[2]) / 1000)
    if redis.call('ZCOUNT', due, '-inf', millis) > 0 then
        return 'RETRY'
    end
    local revision = redis.call('HGET', meta, 'hold-revision') or '0'
    if ARGV[7] ~= '' and ARGV[7] ~= revision then
        return 'RETRY'
    end
    local first, size = tonumber(ARGV[5]), tonumber(ARGV[6])
    local members = redis.call('ZRANGE', due, first, first + size - 1)
    for _, member in ipairs(members) do
        if not validMember(session, version, member) then
            return 'UNTRUSTED'
        end
    end
    return revision .. '|' .. tostring(redis.call('ZCARD', due)) .. '|' .. table.concat(members, '|')
end
local user, request = ARGV[4], ARGV[5]
local tuple = session .. ':' .. version .. ':' .. user
local member = user .. ':' .. request
if op == 'postpone' then
    local scheduled = redis.call('ZSCORE', due, member)
    if server ~= ARGV[6] or not scheduled or not validMember(session, version, member) then
        return 'NOT_FOUND'
    end
    if tonumber(ARGV[7]) > tonumber(scheduled) then
        redis.call('ZADD', due, 'XX', ARGV[7], member)
        redis.call('HINCRBY', meta, 'hold-revision', 1)
    end
    return 'POSTPONED'
end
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
        if a == session and u == user then
            return 'UNTRUSTED'
        end
        return 'REQUEST_CONFLICT'
    end
elseif owner == request then
    return 'UNTRUSTED'
end
-- A competing submission may have settled since the frontend saw a definite negative.
if op == 'reserve' and not mapped and recovering() then return 'PAUSED' end
if op == 'reserve' and not mapped and (ARGV[11] == 'ABSENT' or ARGV[11] == 'MAYBE') then
    if not readyFilter() or (ARGV[11] == 'ABSENT' and bloom(bitmap, request, false)) then return 'RECHECK' end
end
if owner and (redis.call('HGET', active, owner) ~= tuple or not redis.call('ZSCORE', due, user .. ':' .. owner)) then
    return 'UNTRUSTED'
end
if mapped and (op == 'find' or op == 'reserve') then
    local stamp = originalArrival(request)
    return stamp and ('HELD:' .. version .. ':' .. stamp) or 'UNTRUSTED'
end
if op == 'find' then return 'NOT_FOUND' end
if op == 'settle' then
    if not mapped then
        return 'NOT_FOUND'
    end
    if not typeIs(arrivals, 'hash') then return 'UNTRUSTED' end
    local action = ARGV[6]
    if action == 'SOLD_OUT' then
        redis.call('HSET', meta, 'state', 'PAUSED')
        return 'SETTLED'
    end
    if action ~= 'LOCKED' then
        local quota = redis.call('HGET', meta, 'quota')
        if quota == '9223372036854775807' then
            return 'UNTRUSTED'
        end
        redis.call('HINCRBY', meta, 'quota', 1)
    end
    if action == 'LOCKED' and ARGV[7] < redis.call('HGET', meta, 'end') then
        if redis.call('HSETNX', ordered, user, request) == 1 then
            redis.call('HINCRBY', meta, 'ordered-count', 1)
        end
    end
    redis.call('HDEL', confirmed, request)
    redis.call('HDEL', arrivals, request)
    redis.call('HDEL', holders, user)
    redis.call('HDEL', active, request)
    redis.call('ZREM', due, member)
    redis.call('HINCRBY', meta, 'hold-revision', 1)
    redis.call('HINCRBY', ledger, 'count', -1)
    if redis.call('HINCRBY', meta, 'count', -1) == 0 then
        redis.call('SREM', directory, session .. ':' .. version)
    end
    if ARGV[8] == 'receipt' then return 'EVAL_SETTLED:' .. nowMillis() end
    return 'SETTLED'
end
local arrived = ARGV[7]
if arrived < redis.call('HGET', meta, 'start') or arrived >= redis.call('HGET', meta, 'end') then
    return 'OUTSIDE_PURCHASE_WINDOW'
end
if state ~= 'ENABLED' or stoppedVersion() then
    return 'PAUSED'
end
local original = redis.call('HGET', ordered, user)
if original then
    return 'ORDER:' .. original
end
if owner then
    return 'OTHER:' .. owner
end
if redis.call('HGET', meta, 'quota') == '0' then
    return 'NO_QUOTA_AVAILABLE'
end
if ARGV[8] ~= 'true' then
    if ARGV[12] then return 'EVAL_OVERLOAD:admission' end
    return 'OVERLOADED'
end
local capacity, delay = tonumber(ARGV[9]), tonumber(ARGV[10])
local valid, _, rate, credit, previous = bucketState()
if not valid then
    return 'UNTRUSTED'
end
if not rate then
    if ARGV[12] then return 'EVAL_OVERLOAD:rate_missing' end
    return 'OVERLOADED'
end
local now = nowMillis()
local effectiveNow
credit, effectiveNow = refill(capacity, rate, credit, previous, now)
if credit < 1000 then
    if ARGV[12] then return 'EVAL_OVERLOAD:token' end
    return 'OVERLOADED'
end
if not typeIs(arrivals, 'hash') then return 'UNTRUSTED' end
-- Mark before creating any hold. A failed reservation may leave harmless extra bits.
if readyFilter() then bloom(bitmap, request, true) end
if redis.call('EXISTS', lease) == 1 and fullBitmap(staging) then bloom(staging, request, true) end
redis.call('HSET', arrivals, request, arrived)
local balance = redis.call('HINCRBY', meta, 'quota', -1)
redis.call('HSET', holders, user, request)
redis.call('HSET', active, request, tuple)
redis.call('HINCRBY', meta, 'count', 1)
redis.call('HINCRBY', ledger, 'count', 1)
redis.call('HSET', ledger, 'credit', credit - 1000, 'last', effectiveNow)
redis.call('ZADD', due, now + delay, member)
redis.call('HINCRBY', meta, 'hold-revision', 1)
redis.call('SADD', directory, session .. ':' .. version)
if ARGV[12] == 'receipt' then return 'EVAL_NEW:' .. now .. ':' .. (now + delay) .. ':' .. balance end
return 'NEW:' .. version
