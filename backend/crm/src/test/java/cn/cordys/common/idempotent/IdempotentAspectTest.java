package cn.cordys.common.idempotent;

import cn.cordys.common.exception.GenericException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IdempotentAspectTest {

    @AfterEach
    void cleanupRequestContext() {
        RequestContextHolder.resetRequestAttributes();
    }

    @Test
    void rejectsDuplicateInvocationWithinTtlWindowAndAllowsDistinctKeys() {
        InMemoryIdempotentStore store = new InMemoryIdempotentStore();
        SampleService target = new SampleService();
        SampleService proxy = createProxy(target, store);

        assertEquals("ok-cust-1", proxy.pick(new PickPayload("cust-1"), false));
        assertThrows(GenericException.class, () -> proxy.pick(new PickPayload("cust-1"), false));
        assertEquals("ok-cust-2", proxy.pick(new PickPayload("cust-2"), false));
        assertEquals(2, target.invocationCount.get());
    }

    @Test
    void releasesTokenWhenMethodThrowsAndAllowsImmediateRetry() {
        InMemoryIdempotentStore store = new InMemoryIdempotentStore();
        SampleService target = new SampleService();
        SampleService proxy = createProxy(target, store);

        assertThrows(IllegalStateException.class, () -> proxy.pick(new PickPayload("cust-retry"), true));
        assertEquals("ok-cust-retry", proxy.pick(new PickPayload("cust-retry"), false));
        assertEquals(2, target.invocationCount.get());
    }

    @Test
    void prefersIdempotencyHeaderOverPayloadKey() {
        InMemoryIdempotentStore store = new InMemoryIdempotentStore();
        SampleService target = new SampleService();
        SampleService proxy = createProxy(target, store);

        MockHttpServletRequest req1 = new MockHttpServletRequest();
        req1.addHeader(IdempotentAspect.HEADER_IDEMPOTENCY_KEY, "req-token-A");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req1));
        assertEquals("ok-cust-same", proxy.pick(new PickPayload("cust-same"), false));

        MockHttpServletRequest req2 = new MockHttpServletRequest();
        req2.addHeader(IdempotentAspect.HEADER_IDEMPOTENCY_KEY, "req-token-B");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req2));
        assertEquals("ok-cust-same", proxy.pick(new PickPayload("cust-same"), false));

        assertThrows(GenericException.class, () -> proxy.pick(new PickPayload("cust-same"), false));
        assertEquals(2, target.invocationCount.get());
    }

    private SampleService createProxy(SampleService target, IdempotentStore store) {
        AspectJProxyFactory factory = new AspectJProxyFactory(target);
        factory.addAspect(new IdempotentAspect(store));
        return factory.getProxy();
    }

    static class PickPayload {
        private final String customerId;

        PickPayload(String customerId) {
            this.customerId = customerId;
        }

        public String getCustomerId() {
            return customerId;
        }
    }

    static class SampleService {
        final AtomicInteger invocationCount = new AtomicInteger();

        @Idempotent(prefix = "test:pick", key = "#payload.customerId", ttlSeconds = 5)
        public String pick(PickPayload payload, boolean shouldFail) {
            invocationCount.incrementAndGet();
            if (shouldFail) {
                throw new IllegalStateException("simulated failure");
            }
            return "ok-" + payload.getCustomerId();
        }
    }

    static class InMemoryIdempotentStore implements IdempotentStore {
        private final Map<String, Entry> entries = new ConcurrentHashMap<>();

        @Override
        public boolean tryAcquire(String fullKey, String token, Duration ttl) {
            long now = System.currentTimeMillis();
            long expiresAt = now + ttl.toMillis();
            Entry existing = entries.compute(fullKey, (k, current) -> {
                if (current == null || current.expiresAt <= now) {
                    return new Entry(token, expiresAt);
                }
                return current;
            });
            return existing.token.equals(token);
        }

        @Override
        public void release(String fullKey, String token) {
            entries.computeIfPresent(fullKey, (k, current) -> current.token.equals(token) ? null : current);
        }

        private record Entry(String token, long expiresAt) {
        }
    }
}
