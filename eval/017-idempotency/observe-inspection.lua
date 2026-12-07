-- 仅在隔离评测 JAR 中运行。前后两次取值与原业务操作位于同一次 EVAL。
local op, activity, version, user, request = unpack(ARGV, 1, 5)
local function record(event)
    local now = redis.call('TIME')
    event.at_us = now[1] .. string.format('%06d', tonumber(now[2]))
    event.activity, event.version = activity, version
    redis.call('RPUSH', 'eval:a2:events', cjson.encode(event))
end
if op == 'due' then
    local result = voucherx_original()
    for owner, id, stamp in string.gmatch(result, '|(%d+):([%x%-]+):([^|]+)') do
        if redis.call('HEXISTS', 'eval:a2:targets', id) == 1 then
            record({op='due', user=owner, request=id, arrived=stamp, cutoff_ms=ARGV[4]})
        end
    end
    return result
end
if op ~= 'reserve' and op ~= 'find' and op ~= 'settle' and op ~= 'postpone' then
    return voucherx_original()
end
local role = redis.call('HGET', 'eval:a2:targets', request)
if not role then return voucherx_original() end
local meta = 'voucherx:activity:' .. activity .. ':' .. version
local before = redis.call('HGET', meta, 'quota')
local result = voucherx_original()
local server = redis.call('HGET', meta, 'server')
local drop = role == 'abandon' and op == 'reserve' and result == 'NEW:' .. version
    and redis.call('SADD', 'eval:a2:dropped', request) == 1
record({op=op, user=user, request=request, result=result, dropped=drop,
    original_arrival=op == 'reserve' and ARGV[7] or false,
    arrived=redis.call('HGET', meta .. ':arrivals', request),
    action=op == 'settle' and ARGV[6] or false, before=before,
    after=redis.call('HGET', meta, 'quota'), holder=redis.call('HGET', meta .. ':holders', user),
    binding=server and redis.call('HGET', 'voucherx:active-claims:' .. server, request),
    due_ms=redis.call('ZSCORE', meta .. ':due', user .. ':' .. request)})
if drop then return redis.error_reply('ERR A2 reservation confirmation unavailable') end
return result
