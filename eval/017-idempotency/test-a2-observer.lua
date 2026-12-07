-- Lua 5.1 的离线探针契约。所有 Redis 命令都由下方内存表响应。
local wrapper, original = arg[1], arg[2]
local function read(path)
    local file = assert(io.open(path))
    local value = file:read('*a')
    file:close()
    return value
end
assert(loadstring('local function voucherx_original()\n' .. read(original) .. '\nend\n' .. read(wrapper)))
local probe = assert(loadfile(wrapper))
local user, first, second = '101', '01234567-89ab-4cde-8fab-0123456789ab', '11234567-89ab-4cde-8fab-0123456789ab'
local meta, binding = 'voucherx:activity:7:1', '7:1:' .. user
local quota, held, cut, events = 1, false, {}, {}
local targets = {[first]='abandon', [second]='observe'}
redis = {}
cjson = {encode=function(e) return e end}
function redis.error_reply(message) return {err=message} end
function redis.call(cmd, key, field, value)
    if cmd == 'TIME' then return {'100', '512'} end
    if cmd == 'RPUSH' then table.insert(events, field); return #events end
    if cmd == 'HEXISTS' then return targets[field] and 1 or 0 end
    if cmd == 'HGET' then
        if key == 'eval:a2:targets' then return targets[field] or false end
        if key == meta .. ':arrivals' then return held and 'stamp' or false end
        if key == meta and field == 'quota' then return tostring(quota) end
        if key == meta and field == 'server' then return 'instance' end
        if key == meta .. ':holders' then return held or false end
        if key == 'voucherx:active-claims:instance' then return held == field and binding or false end
    end
    if cmd == 'ZSCORE' then return held and '115000' or false end
    if cmd == 'SADD' then
        if cut[field] then return 0 end
        cut[field] = true
        return 1
    end
    error('unexpected command ' .. cmd)
end
local function invoke(args, original_operation)
    ARGV, voucherx_original = args, original_operation
    return probe()
end
local function reserve(id)
    return invoke({'reserve','7','1',user,id}, function()
        if held == id then return 'HELD:1' end
        if quota == 0 then return 'NO_QUOTA_AVAILABLE' end
        quota, held = quota - 1, id
        return 'NEW:1'
    end)
end
assert(reserve(first).err)
assert(events[1].before == '1' and events[1].after == '0' and events[1].binding == binding)
assert(events[1].dropped and events[1].at_us == '100000512')
assert(reserve(first) == 'HELD:1' and not events[2].dropped)
assert(reserve(second) == 'NO_QUOTA_AVAILABLE' and not events[3].dropped)
invoke({'due','7','1','115000','8'}, function() return 'instance|' .. user .. ':' .. first .. ':stamp' end)
assert(events[4].op == 'due' and events[4].request == first and events[4].cutoff_ms == '115000')
invoke({'settle','7','1',user,first,'GRANTED'}, function()
    held = false
    return 'SETTLED'
end)
assert(events[5].before == '0' and events[5].after == '0' and events[5].action == 'GRANTED')
assert(events[5].holder == false and events[5].binding == false and events[5].due_ms == false)
assert(reserve(second) == 'NO_QUOTA_AVAILABLE' and not events[6].dropped)
assert(invoke({'server'},function() return 'instance' end) == 'instance' and #events == 6)
print('A2 Lua probe offline OK')
