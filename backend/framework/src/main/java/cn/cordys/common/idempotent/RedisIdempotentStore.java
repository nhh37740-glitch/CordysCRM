package cn.cordys.common.idempotent;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Redis-backed idempotency store using atomic SET NX EX and Lua compare-and-delete.
 */
@Slf4j
@Component
public class RedisIdempotentStore implements IdempotentStore {

    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;

    public RedisIdempotentStore(ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        this.stringRedisTemplate = redisTemplateProvider.getIfAvailable();
    }

    @Override
    public boolean tryAcquire(String fullKey, String token, Duration ttl) {
        if (stringRedisTemplate == null) {
            return true;
        }
        Boolean acquired = stringRedisTemplate.opsForValue().setIfAbsent(fullKey, token, ttl);
        return Boolean.TRUE.equals(acquired);
    }

    @Override
    public void release(String fullKey, String token) {
        if (stringRedisTemplate == null) {
            return;
        }
        try {
            stringRedisTemplate.execute(RELEASE_SCRIPT, List.of(fullKey), token);
        } catch (Exception e) {
            log.warn("Failed to release idempotency key {}: {}", fullKey, e.getMessage());
        }
    }
}
