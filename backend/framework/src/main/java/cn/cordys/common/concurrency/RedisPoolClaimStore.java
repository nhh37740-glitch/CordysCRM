package cn.cordys.common.concurrency;

import cn.cordys.common.exception.GenericException;
import cn.cordys.common.response.result.CrmHttpResultCode;
import lombok.extern.slf4j.Slf4j;
import org.redisson.Redisson;
import org.redisson.api.RLock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Redis Lua + Redisson implementation of {@link PoolClaimStore}.
 */
@Slf4j
@Component
public class RedisPoolClaimStore implements PoolClaimStore {

    private static final DefaultRedisScript<Long> CLAIM_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('set', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then return 1 else return 0 end",
            Long.class
    );

    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private static final DefaultRedisScript<Long> SHORTEN_TTL_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;
    private final Redisson redisson;

    public RedisPoolClaimStore(ObjectProvider<StringRedisTemplate> redisTemplateProvider,
                               ObjectProvider<Redisson> redissonProvider) {
        this.stringRedisTemplate = redisTemplateProvider.getIfAvailable();
        this.redisson = redissonProvider.getIfAvailable();
    }

    @Override
    public boolean tryClaimResource(String key, String token, Duration ttl) {
        if (stringRedisTemplate == null) {
            return true;
        }
        Long result = stringRedisTemplate.execute(
                CLAIM_SCRIPT,
                List.of(key),
                token,
                String.valueOf(Math.max(1L, ttl.toMillis()))
        );
        return Long.valueOf(1L).equals(result);
    }

    @Override
    public void releaseResourceClaim(String key, String token) {
        if (stringRedisTemplate == null) {
            return;
        }
        try {
            stringRedisTemplate.execute(RELEASE_SCRIPT, List.of(key), token);
        } catch (Exception e) {
            log.warn("Failed to release pool claim key {}: {}", key, e.getMessage());
        }
    }

    @Override
    public void shortenClaimTtl(String key, String token, Duration ttl) {
        if (stringRedisTemplate == null) {
            return;
        }
        try {
            stringRedisTemplate.execute(
                    SHORTEN_TTL_SCRIPT,
                    List.of(key),
                    token,
                    String.valueOf(Math.max(1L, ttl.toMillis()))
            );
        } catch (Exception e) {
            log.warn("Failed to shorten pool claim TTL for {}: {}", key, e.getMessage());
        }
    }

    @Override
    public <T> T executeWithUserLock(String lockKey, Duration waitTime, Duration leaseTime, Supplier<T> action) {
        if (redisson == null) {
            return action.get();
        }
        RLock lock = redisson.getLock(lockKey);
        boolean locked = false;
        try {
            locked = lock.tryLock(waitTime.toMillis(), leaseTime.toMillis(), TimeUnit.MILLISECONDS);
            if (!locked) {
                throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED,
                        "Concurrent pick in progress for current user, please retry");
            }
            return action.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED, "Interrupted while acquiring pick lock");
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
