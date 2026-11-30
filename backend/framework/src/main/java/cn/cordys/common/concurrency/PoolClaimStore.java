package cn.cordys.common.concurrency;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Storage and distributed-lock abstraction for concurrent public-pool claims.
 */
public interface PoolClaimStore {

    /**
     * Atomically pre-claims a pool resource key using NX semantics.
     */
    boolean tryClaimResource(String key, String token, Duration ttl);

    /**
     * Releases a pre-claimed resource key only if owned by {@code token}.
     */
    void releaseResourceClaim(String key, String token);

    /**
     * Shortens the guard TTL after DB commit so trailing concurrent callers still fail fast.
     */
    void shortenClaimTtl(String key, String token, Duration ttl);

    /**
     * Executes {@code action} while holding a user-level quota lock.
     */
    <T> T executeWithUserLock(String lockKey, Duration waitTime, Duration leaseTime, Supplier<T> action);
}
