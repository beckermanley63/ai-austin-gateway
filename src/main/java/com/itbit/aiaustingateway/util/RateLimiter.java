package com.itbit.aiaustingateway.util;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.Collections;

@Component
public class RateLimiter {

    private final StringRedisTemplate redisTemplate;

    public RateLimiter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    // Lua 脚本：保证“检查次数 + 自增 + 设置过期时间”在 Redis 中原子执行，防高并发超发
    private static final String LUA_SCRIPT =
            "local current = redis.call('get', KEYS[1]) " +
                    "if current and tonumber(current) >= tonumber(ARGV[1]) then " +
                    "    return 0 " +
                    "end " +
                    "current = redis.call('incr', KEYS[1]) " +
                    "if tonumber(current) == 1 then " +
                    "    redis.call('expire', KEYS[1], ARGV[2]) " +
                    "end " +
                    "return 1";

    public boolean isAllowed(String key, int limit, int timeoutSeconds) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>(LUA_SCRIPT, Long.class);
        Long result = redisTemplate.execute(
                script,
                Collections.singletonList(key),
                String.valueOf(limit),
                String.valueOf(timeoutSeconds)
        );
        return result != null && result == 1L;
    }
}