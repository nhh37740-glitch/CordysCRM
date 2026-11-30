package cn.cordys.common.idempotent;

import java.time.Duration;

/**
 * Storage abstraction for distributed idempotency tokens.
 */
public interface IdempotentStore {

    /**
     * Atomically acquires the idempotency slot if absent.
     *
     * @param fullKey unique lock key
     * @param token   caller-owned token
     * @param ttl     retention duration
     * @return true if acquired, false if a matching request is already in-flight/recent
     */
    boolean tryAcquire(String fullKey, String token, Duration ttl);

    /**
     * Releases the slot only if the stored value matches {@code token}.
     *
     * @param fullKey unique lock key
     * @param token   caller-owned token
     */
    void release(String fullKey, String token);
}
