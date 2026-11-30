package cn.cordys.common.concurrency;

import cn.cordys.common.exception.GenericException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PoolPickConcurrencyGuardTest {

    @Test
    void fiftyVirtualThreadsRacingSameCustomerOnlyOneSucceedsAndHitsActionOnce() throws Exception {
        InMemoryPoolClaimStore store = new InMemoryPoolClaimStore();
        PoolPickConcurrencyGuard guard = new PoolPickConcurrencyGuard(store);

        int threads = 50;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger dbExecutions = new AtomicInteger();
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger rejectedCount = new AtomicInteger();
        AtomicBoolean claimedInDb = new AtomicBoolean(false);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final String userId = "sales-" + i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    try {
                        guard.executeSinglePick("customer", "org-1", userId, "cust-hot-1", () -> {
                            dbExecutions.incrementAndGet();
                            if (!claimedInDb.compareAndSet(false, true)) {
                                throw new IllegalStateException("duplicate DB write");
                            }
                            sleepQuietly(15);
                        });
                        successCount.incrementAndGet();
                    } catch (GenericException ex) {
                        rejectedCount.incrementAndGet();
                    }
                    return null;
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        }

        assertEquals(1, successCount.get());
        assertEquals(threads - 1, rejectedCount.get());
        assertEquals(1, dbExecutions.get());
    }

    @Test
    void userQuotaLockPreventsQuotaOversubscriptionAcrossDifferentCustomers() throws Exception {
        InMemoryPoolClaimStore store = new InMemoryPoolClaimStore();
        PoolPickConcurrencyGuard guard = new PoolPickConcurrencyGuard(store);

        int attempts = 10;
        int quotaLimit = 3;
        AtomicInteger userOwnedCount = new AtomicInteger(0);
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger rejectedCount = new AtomicInteger();
        CountDownLatch ready = new CountDownLatch(attempts);
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < attempts; i++) {
                final String customerId = "cust-" + i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    try {
                        guard.executeSinglePick("customer", "org-1", "sales-A", customerId, () -> {
                            int current = userOwnedCount.get();
                            sleepQuietly(10);
                            if (current >= quotaLimit) {
                                throw new GenericException("quota exceeded");
                            }
                            userOwnedCount.set(current + 1);
                        });
                        successCount.incrementAndGet();
                    } catch (GenericException ex) {
                        rejectedCount.incrementAndGet();
                    }
                    return null;
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        }

        assertEquals(quotaLimit, successCount.get());
        assertEquals(attempts - quotaLimit, rejectedCount.get());
        assertEquals(quotaLimit, userOwnedCount.get());
    }

    @Test
    void releasesClaimWhenActionThrowsAndRollsBackPartialBatchClaims() {
        InMemoryPoolClaimStore store = new InMemoryPoolClaimStore();
        PoolPickConcurrencyGuard guard = new PoolPickConcurrencyGuard(store);

        assertThrows(IllegalStateException.class, () ->
                guard.executeSinglePick("clue", "org-1", "sales-1", "clue-1", () -> {
                    throw new IllegalStateException("db timeout");
                }));

        AtomicBoolean retried = new AtomicBoolean(false);
        guard.executeSinglePick("clue", "org-1", "sales-2", "clue-1", () -> retried.set(true));
        assertTrue(retried.get());

        // Pre-claim clue-b so a batch pick of [clue-a, clue-b, clue-c] rolls back clue-a
        assertTrue(store.tryClaimResource("crm:pool:claim:clue:org-1:clue-b", "other", Duration.ofSeconds(10)));
        assertThrows(GenericException.class, () ->
                guard.executeBatchPick("clue", "org-1", "sales-1", List.of("clue-c", "clue-b", "clue-a"), () -> {
                }));
        assertFalse(store.isClaimed("crm:pool:claim:clue:org-1:clue-a"));
        assertFalse(store.isClaimed("crm:pool:claim:clue:org-1:clue-c"));
        assertTrue(store.isClaimed("crm:pool:claim:clue:org-1:clue-b"));
    }

    @Test
    void virtualThreadsCompleteHighConcurrencyIoBatchWithoutErrors() throws Exception {
        InMemoryPoolClaimStore store = new InMemoryPoolClaimStore();
        PoolPickConcurrencyGuard guard = new PoolPickConcurrencyGuard(store);

        int requests = 200;
        long vtElapsedMs = runSimulatedIoBatch(requests, guard, Executors.newVirtualThreadPerTaskExecutor(), "vt");
        long ptElapsedMs = runSimulatedIoBatch(requests, guard, Executors.newFixedThreadPool(8), "pt");

        System.out.printf("PoolPick benchmark (%d requests, 10ms I/O each): virtualThreads=%dms, platformPool8=%dms%n",
                requests, vtElapsedMs, ptElapsedMs);
        assertTrue(vtElapsedMs < ptElapsedMs + 200);
    }

    private long runSimulatedIoBatch(int requests, PoolPickConcurrencyGuard guard,
                                     ExecutorService executor, String prefix) throws Exception {
        AtomicInteger completed = new AtomicInteger();
        long startNs = System.nanoTime();
        try (executor) {
            List<Future<?>> futures = new ArrayList<>(requests);
            for (int i = 0; i < requests; i++) {
                final int idx = i;
                futures.add(executor.submit(() -> {
                    guard.executeSinglePick("customer", "org-bench", prefix + "-user-" + idx,
                            prefix + "-cust-" + idx, () -> {
                                sleepQuietly(10);
                                completed.incrementAndGet();
                            });
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
        }
        assertEquals(requests, completed.get());
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static class InMemoryPoolClaimStore implements PoolClaimStore {
        private final Map<String, ClaimEntry> claims = new ConcurrentHashMap<>();
        private final Map<String, ReentrantLock> userLocks = new ConcurrentHashMap<>();

        @Override
        public boolean tryClaimResource(String key, String token, Duration ttl) {
            long now = System.currentTimeMillis();
            long expiresAt = now + ttl.toMillis();
            ClaimEntry current = claims.compute(key, (k, existing) -> {
                if (existing == null || existing.expiresAt <= now) {
                    return new ClaimEntry(token, expiresAt);
                }
                return existing;
            });
            return current.token.equals(token);
        }

        @Override
        public void releaseResourceClaim(String key, String token) {
            claims.computeIfPresent(key, (k, existing) -> existing.token.equals(token) ? null : existing);
        }

        @Override
        public void shortenClaimTtl(String key, String token, Duration ttl) {
            long newExpiresAt = System.currentTimeMillis() + ttl.toMillis();
            claims.computeIfPresent(key, (k, existing) ->
                    existing.token.equals(token) ? new ClaimEntry(token, newExpiresAt) : existing);
        }

        @Override
        public <T> T executeWithUserLock(String lockKey, Duration waitTime, Duration leaseTime, Supplier<T> action) {
            ReentrantLock lock = userLocks.computeIfAbsent(lockKey, k -> new ReentrantLock());
            boolean acquired = false;
            try {
                acquired = lock.tryLock(waitTime.toMillis(), TimeUnit.MILLISECONDS);
                if (!acquired) {
                    throw new GenericException("Concurrent pick in progress for current user");
                }
                return action.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new GenericException("Interrupted waiting for lock");
            } finally {
                if (acquired && lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            }
        }

        boolean isClaimed(String key) {
            ClaimEntry entry = claims.get(key);
            return entry != null && entry.expiresAt > System.currentTimeMillis();
        }

        private record ClaimEntry(String token, long expiresAt) {
        }
    }
}
