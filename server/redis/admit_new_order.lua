local function admit(key_input, limit_input, window_ms_input)
    local key = key_input[1]
    local limit = tonumber(limit_input)
    local window_ms = tonumber(window_ms_input)

    if limit <= 0 then
        return {0, window_ms}
    end

    local used = redis.call("GET", key)
    if not used then
        redis.call("SET", key, 1, "PX", window_ms)
        return {1, 0}
    end

    -- 查剩余时间毫秒数，如果遇到没设过期时间的脏 key (pttl -1 为未设置时间， -2 为 key 不存在)，则顺手补上时间
    local pttl = redis.call("PTTL", key)
    if pttl < 0 then
        redis.call("PEXPIRE", key, window_ms)
        pttl = window_ms
    end

    if tonumber(used) >= limit then
        return {0, pttl}
    end

    redis.call("INCR", key)
    return {1, 0}
end

return admit(KEYS, ARGV[1], ARGV[2])