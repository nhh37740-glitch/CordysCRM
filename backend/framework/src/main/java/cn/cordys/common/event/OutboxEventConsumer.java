package cn.cordys.common.event;

import cn.cordys.common.idempotent.IdempotentStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Consumes domain events from Redis Streams with idempotent deduplication,
 * exponential backoff retries, XACK, and DLQ dead-letter routing.
 */
@Slf4j
@Component
public class OutboxEventConsumer {

    public static final String CONSUMER_GROUP = "cordys-crm-group";
    private static final Duration CONSUME_DEDUP_TTL = Duration.ofMinutes(10);
    private static final long DEFAULT_BASE_BACKOFF_MS = 1_000L;

    private final OutboxEventRepository repository;
    private final EventStreamTransport transport;
    private final IdempotentStore idempotentStore;
    private final List<CrmDomainEventHandler> handlers;
    private final Clock clock;
    private final long baseBackoffMs;
    private final String consumerName;
    private volatile boolean groupInitialized = false;

    @Autowired
    public OutboxEventConsumer(OutboxEventRepository repository,
                               EventStreamTransport transport,
                               IdempotentStore idempotentStore,
                               ObjectProvider<List<CrmDomainEventHandler>> handlersProvider) {
        this(
                repository,
                transport,
                idempotentStore,
                handlersProvider.getIfAvailable(List::of),
                Clock.systemUTC(),
                DEFAULT_BASE_BACKOFF_MS,
                "consumer-" + UUID.randomUUID().toString().substring(0, 8)
        );
    }

    public OutboxEventConsumer(OutboxEventRepository repository,
                               EventStreamTransport transport,
                               IdempotentStore idempotentStore,
                               List<CrmDomainEventHandler> handlers,
                               Clock clock,
                               long baseBackoffMs,
                               String consumerName) {
        this.repository = repository;
        this.transport = transport;
        this.idempotentStore = idempotentStore;
        this.handlers = handlers == null ? List.of() : handlers;
        this.clock = clock;
        this.baseBackoffMs = Math.max(1L, baseBackoffMs);
        this.consumerName = consumerName;
    }

    public int pollAndProcess(int batchSize) {
        if (!groupInitialized) {
            transport.ensureConsumerGroup(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP);
            groupInitialized = true;
        }
        List<StreamRecordMessage> messages = transport.readGroup(
                OutboxEventPublisher.MAIN_STREAM_KEY,
                CONSUMER_GROUP,
                consumerName,
                batchSize
        );
        int processed = 0;
        for (StreamRecordMessage message : messages) {
            if (processMessage(message)) {
                processed++;
            }
        }
        return processed;
    }

    boolean processMessage(StreamRecordMessage message) {
        OutboxEvent incoming = message.event();
        if (incoming == null || incoming.getId() == null) {
            transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, message.messageId());
            return false;
        }

        Optional<OutboxEvent> persistedOpt = repository.findById(incoming.getId());
        if (persistedOpt.isPresent()) {
            OutboxEventStatus currentStatus = persistedOpt.get().getStatus();
            if (currentStatus == OutboxEventStatus.CONSUMED || currentStatus == OutboxEventStatus.DEAD) {
                transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, message.messageId());
                return false;
            }
        }

        String dedupKey = "crm:idem:outbox:consume:" + incoming.getId();
        String dedupToken = UUID.randomUUID().toString();
        if (!idempotentStore.tryAcquire(dedupKey, dedupToken, CONSUME_DEDUP_TTL)) {
            transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, message.messageId());
            return false;
        }

        OutboxEvent effectiveEvent = persistedOpt.orElse(incoming);
        long now = clock.millis();
        try {
            dispatchToHandlers(effectiveEvent);
            repository.markConsumed(effectiveEvent.getId(), now);
            transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, message.messageId());
            return true;
        } catch (Exception ex) {
            idempotentStore.release(dedupKey, dedupToken);
            handleFailure(effectiveEvent, message.messageId(), ex, now);
            return false;
        }
    }

    private void dispatchToHandlers(OutboxEvent event) {
        for (CrmDomainEventHandler handler : handlers) {
            String supported = handler.supportedEventType();
            if ("*".equals(supported) || supported.equals(event.getEventType())) {
                handler.handle(event);
            }
        }
    }

    private void handleFailure(OutboxEvent event, String messageId, Exception ex, long now) {
        int nextRetry = event.getRetryCount() + 1;
        int maxRetries = Math.max(1, event.getMaxRetries());
        String error = OutboxEventPublisher.truncateError(ex.getMessage());

        if (nextRetry >= maxRetries) {
            repository.markDead(event.getId(), nextRetry, error, now);
            transport.publishToDlq(OutboxEventPublisher.DLQ_STREAM_KEY, event, error);
            transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, messageId);
            log.error("Outbox event {} exhausted retries ({}/{}), routed to DLQ: {}",
                    event.getId(), nextRetry, maxRetries, error);
        } else {
            long backoff = OutboxEventPublisher.computeBackoffMs(baseBackoffMs, nextRetry);
            long nextRetryTime = now + backoff;
            repository.markRetryPending(event.getId(), nextRetry, nextRetryTime, error, now);
            transport.acknowledge(OutboxEventPublisher.MAIN_STREAM_KEY, CONSUMER_GROUP, messageId);
            log.warn("Outbox event {} consumption failed (attempt {}/{}), scheduled retry at {}: {}",
                    event.getId(), nextRetry, maxRetries, nextRetryTime, error);
        }
    }
}
