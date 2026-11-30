package cn.cordys.common.event;

import cn.cordys.common.idempotent.IdempotentStore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxEventBusTest {

    @Test
    void publishesToOutboxAndTransitionsToPublishedAndConsumedOnHappyPath() {
        MutableClock clock = new MutableClock(1_000_000L);
        InMemoryOutboxRepository repo = new InMemoryOutboxRepository();
        InMemoryStreamTransport transport = new InMemoryStreamTransport();
        InMemoryIdempotentStore dedupStore = new InMemoryIdempotentStore();

        AtomicInteger handled = new AtomicInteger();
        OutboxEventPublisher publisher = new OutboxEventPublisher(repo, transport, clock, 100L);
        OutboxEventConsumer consumer = new OutboxEventConsumer(
                repo, transport, dedupStore,
                List.of(handlerFor(CrmEventType.POOL_CUSTOMER_CLAIMED, e -> handled.incrementAndGet())),
                clock, 100L, "test-consumer"
        );

        OutboxEvent event = publisher.publish(
                CrmEventType.POOL_CUSTOMER_CLAIMED,
                "CUSTOMER",
                "cust-1",
                "org-1",
                Map.of("customerId", "cust-1")
        );

        assertEquals(OutboxEventStatus.PUBLISHED, repo.findById(event.getId()).orElseThrow().getStatus());
        assertEquals(1, consumer.pollAndProcess(10));
        assertEquals(1, handled.get());
        assertEquals(OutboxEventStatus.CONSUMED, repo.findById(event.getId()).orElseThrow().getStatus());
        assertEquals(1, transport.ackedIds.size());
    }

    @Test
    void retriesViaPollerAfterTransientTransportOutage() {
        MutableClock clock = new MutableClock(1_000_000L);
        InMemoryOutboxRepository repo = new InMemoryOutboxRepository();
        InMemoryStreamTransport transport = new InMemoryStreamTransport();
        transport.failPublish.set(true);

        OutboxEventPublisher publisher = new OutboxEventPublisher(repo, transport, clock, 500L);
        OutboxEvent event = publisher.publish(
                CrmEventType.FOLLOW_UP_RECORD_CREATED,
                "FOLLOW_UP_RECORD",
                "rec-1",
                "org-1",
                Map.of("recordId", "rec-1")
        );

        OutboxEvent afterFail = repo.findById(event.getId()).orElseThrow();
        assertEquals(OutboxEventStatus.PENDING, afterFail.getStatus());
        assertEquals(1, afterFail.getRetryCount());
        assertEquals(1_000_500L, afterFail.getNextRetryTime());

        // Not due yet at +100ms
        clock.advanceMillis(100L);
        transport.failPublish.set(false);
        assertEquals(0, publisher.relayDuePendingEvents(10));

        // Due at +500ms -> relays cleanly
        clock.advanceMillis(400L);
        assertEquals(1, publisher.relayDuePendingEvents(10));
        assertEquals(OutboxEventStatus.PUBLISHED, repo.findById(event.getId()).orElseThrow().getStatus());
    }

    @Test
    void deduplicatesRedeliveredStreamMessageAndAcksWithoutDoubleExecution() {
        MutableClock clock = new MutableClock(2_000_000L);
        InMemoryOutboxRepository repo = new InMemoryOutboxRepository();
        InMemoryStreamTransport transport = new InMemoryStreamTransport();
        InMemoryIdempotentStore dedupStore = new InMemoryIdempotentStore();

        AtomicInteger handled = new AtomicInteger();
        OutboxEventPublisher publisher = new OutboxEventPublisher(repo, transport, clock, 100L);
        OutboxEventConsumer consumer = new OutboxEventConsumer(
                repo, transport, dedupStore,
                List.of(handlerFor(CrmEventType.POOL_CUSTOMER_CLAIMED, e -> handled.incrementAndGet())),
                clock, 100L, "test-consumer"
        );

        OutboxEvent event = publisher.publish(
                CrmEventType.POOL_CUSTOMER_CLAIMED, "CUSTOMER", "cust-2", "org-1", Map.of("id", "cust-2"));
        // Simulate duplicate redelivery in stream
        transport.publish(OutboxEventPublisher.MAIN_STREAM_KEY, event);

        int processed = consumer.pollAndProcess(10);
        assertEquals(1, processed);
        assertEquals(1, handled.get());
        assertEquals(2, transport.ackedIds.size());
    }

    @Test
    void appliesExponentialBackoffAndRecoversOnSubsequentAttempt() {
        MutableClock clock = new MutableClock(3_000_000L);
        InMemoryOutboxRepository repo = new InMemoryOutboxRepository();
        InMemoryStreamTransport transport = new InMemoryStreamTransport();
        InMemoryIdempotentStore dedupStore = new InMemoryIdempotentStore();

        AtomicInteger attempts = new AtomicInteger();
        OutboxEventPublisher publisher = new OutboxEventPublisher(repo, transport, clock, 200L);
        OutboxEventConsumer consumer = new OutboxEventConsumer(
                repo, transport, dedupStore,
                List.of(handlerFor(CrmEventType.FOLLOW_UP_RECORD_CREATED, e -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw new IllegalStateException("downstream timeout");
                    }
                })),
                clock, 200L, "test-consumer"
        );

        OutboxEvent event = publisher.publish(
                CrmEventType.FOLLOW_UP_RECORD_CREATED, "FOLLOW_UP_RECORD", "rec-2", "org-1", Map.of("id", "rec-2"));

        assertEquals(0, consumer.pollAndProcess(10));
        OutboxEvent retryScheduled = repo.findById(event.getId()).orElseThrow();
        assertEquals(OutboxEventStatus.PENDING, retryScheduled.getStatus());
        assertEquals(1, retryScheduled.getRetryCount());
        assertEquals(3_000_200L, retryScheduled.getNextRetryTime());

        clock.advanceMillis(200L);
        assertEquals(1, publisher.relayDuePendingEvents(10));
        assertEquals(1, consumer.pollAndProcess(10));
        assertEquals(2, attempts.get());
        assertEquals(OutboxEventStatus.CONSUMED, repo.findById(event.getId()).orElseThrow().getStatus());
    }

    @Test
    void routesExhaustedEventToDlqAndMarksDead() {
        MutableClock clock = new MutableClock(4_000_000L);
        InMemoryOutboxRepository repo = new InMemoryOutboxRepository();
        InMemoryStreamTransport transport = new InMemoryStreamTransport();
        InMemoryIdempotentStore dedupStore = new InMemoryIdempotentStore();

        OutboxEventPublisher publisher = new OutboxEventPublisher(repo, transport, clock, 100L);
        OutboxEventConsumer consumer = new OutboxEventConsumer(
                repo, transport, dedupStore,
                List.of(handlerFor(CrmEventType.POOL_CUSTOMER_CLAIMED, e -> {
                    throw new IllegalStateException("permanent failure");
                })),
                clock, 100L, "test-consumer"
        );

        OutboxEvent event = publisher.publish(
                CrmEventType.POOL_CUSTOMER_CLAIMED, "CUSTOMER", "cust-dead", "org-1", Map.of("id", "cust-dead"));

        // Attempt 1 (retryCount 0 -> 1, backoff 100ms)
        consumer.pollAndProcess(10);
        clock.advanceMillis(100L);
        publisher.relayDuePendingEvents(10);

        // Attempt 2 (retryCount 1 -> 2, backoff 200ms)
        consumer.pollAndProcess(10);
        clock.advanceMillis(200L);
        publisher.relayDuePendingEvents(10);

        // Attempt 3 (retryCount 2 -> 3 >= maxRetries 3 -> DEAD + DLQ)
        consumer.pollAndProcess(10);

        OutboxEvent dead = repo.findById(event.getId()).orElseThrow();
        assertEquals(OutboxEventStatus.DEAD, dead.getStatus());
        assertEquals(3, dead.getRetryCount());
        assertTrue(dead.getLastError().contains("permanent failure"));
        assertEquals(1, transport.dlqEvents.size());
        assertEquals(3, transport.ackedIds.size());
    }

    private static CrmDomainEventHandler handlerFor(String eventType, java.util.function.Consumer<OutboxEvent> fn) {
        return new CrmDomainEventHandler() {
            @Override
            public String supportedEventType() {
                return eventType;
            }

            @Override
            public void handle(OutboxEvent event) {
                fn.accept(event);
            }
        };
    }

    static class MutableClock extends Clock {
        private long currentMillis;

        MutableClock(long initialMillis) {
            this.currentMillis = initialMillis;
        }

        void advanceMillis(long delta) {
            this.currentMillis += delta;
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(currentMillis);
        }
    }

    static class InMemoryOutboxRepository implements OutboxEventRepository {
        private final Map<String, OutboxEvent> store = new ConcurrentHashMap<>();

        @Override
        public void insert(OutboxEvent event) {
            store.put(event.getId(), copy(event));
        }

        @Override
        public Optional<OutboxEvent> findById(String id) {
            return Optional.ofNullable(store.get(id)).map(this::copy);
        }

        @Override
        public List<OutboxEvent> findDuePendingEvents(long nowMillis, int limit) {
            return store.values().stream()
                    .filter(e -> e.getStatus() == OutboxEventStatus.PENDING && e.getNextRetryTime() <= nowMillis)
                    .sorted(java.util.Comparator.comparingLong(OutboxEvent::getCreateTime))
                    .limit(limit)
                    .map(this::copy)
                    .toList();
        }

        @Override
        public void markPublished(String id, String streamMessageId, long updateTime) {
            store.computeIfPresent(id, (k, e) -> {
                e.setStatus(OutboxEventStatus.PUBLISHED);
                e.setStreamMessageId(streamMessageId);
                e.setUpdateTime(updateTime);
                return e;
            });
        }

        @Override
        public void markConsumed(String id, long updateTime) {
            store.computeIfPresent(id, (k, e) -> {
                e.setStatus(OutboxEventStatus.CONSUMED);
                e.setUpdateTime(updateTime);
                return e;
            });
        }

        @Override
        public void markRetryPending(String id, int retryCount, long nextRetryTime, String lastError, long updateTime) {
            store.computeIfPresent(id, (k, e) -> {
                e.setStatus(OutboxEventStatus.PENDING);
                e.setRetryCount(retryCount);
                e.setNextRetryTime(nextRetryTime);
                e.setLastError(lastError);
                e.setUpdateTime(updateTime);
                return e;
            });
        }

        @Override
        public void markDead(String id, int retryCount, String lastError, long updateTime) {
            store.computeIfPresent(id, (k, e) -> {
                e.setStatus(OutboxEventStatus.DEAD);
                e.setRetryCount(retryCount);
                e.setLastError(lastError);
                e.setUpdateTime(updateTime);
                return e;
            });
        }

        private OutboxEvent copy(OutboxEvent src) {
            return OutboxEvent.builder()
                    .id(src.getId())
                    .eventType(src.getEventType())
                    .aggregateType(src.getAggregateType())
                    .aggregateId(src.getAggregateId())
                    .organizationId(src.getOrganizationId())
                    .payload(src.getPayload())
                    .status(src.getStatus())
                    .retryCount(src.getRetryCount())
                    .maxRetries(src.getMaxRetries())
                    .nextRetryTime(src.getNextRetryTime())
                    .streamMessageId(src.getStreamMessageId())
                    .lastError(src.getLastError())
                    .createTime(src.getCreateTime())
                    .updateTime(src.getUpdateTime())
                    .build();
        }
    }

    static class InMemoryStreamTransport implements EventStreamTransport {
        final AtomicBoolean failPublish = new AtomicBoolean(false);
        final List<StreamRecordMessage> stream = new ArrayList<>();
        final List<String> ackedIds = new ArrayList<>();
        final List<OutboxEvent> dlqEvents = new ArrayList<>();
        private int seq = 0;

        @Override
        public String publish(String streamKey, OutboxEvent event) {
            if (failPublish.get()) {
                throw new IllegalStateException("redis unreachable");
            }
            String msgId = "1-" + (++seq);
            stream.add(new StreamRecordMessage(msgId, event));
            return msgId;
        }

        @Override
        public void ensureConsumerGroup(String streamKey, String groupName) {
        }

        @Override
        public List<StreamRecordMessage> readGroup(String streamKey, String groupName, String consumerName, int count) {
            List<StreamRecordMessage> pending = stream.stream()
                    .filter(m -> !ackedIds.contains(m.messageId()))
                    .limit(count)
                    .toList();
            return new ArrayList<>(pending);
        }

        @Override
        public void acknowledge(String streamKey, String groupName, String messageId) {
            ackedIds.add(messageId);
        }

        @Override
        public String publishToDlq(String dlqStreamKey, OutboxEvent event, String errorReason) {
            dlqEvents.add(event);
            return "dlq-" + dlqEvents.size();
        }
    }

    static class InMemoryIdempotentStore implements IdempotentStore {
        private final Map<String, String> keys = new ConcurrentHashMap<>();

        @Override
        public boolean tryAcquire(String fullKey, String token, Duration ttl) {
            return keys.putIfAbsent(fullKey, token) == null;
        }

        @Override
        public void release(String fullKey, String token) {
            keys.remove(fullKey, token);
        }
    }
}
