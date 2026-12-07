-- 在隔离实验 JAR 中调用原脚本后才观察结果。应用发布制品不包含此包装。
local result = voucherx_original()
local op, activity, version, user, request = unpack(ARGV, 1, 5)
if op ~= 'reserve' and op ~= 'find' and op ~= 'settle' then
    return result
end
local arm = redis.call('HGET', 'eval:a1:targets', request)
if not arm then
    return result
end
local drop = op == 'reserve' and result == 'NEW:' .. version and arm == 'fault'
    and redis.call('SADD', 'eval:a1:dropped', request) == 1
local now = redis.call('TIME')
redis.call('RPUSH', 'eval:a1:events', cjson.encode({
    op=op, activity=activity, version=version, user=user, request=request, result=result,
    at_us=now[1] .. string.format('%06d', tonumber(now[2])), dropped=drop and true or false
}))
if drop then
    return redis.error_reply('ERR A1 reservation confirmation unavailable')
end
return result
