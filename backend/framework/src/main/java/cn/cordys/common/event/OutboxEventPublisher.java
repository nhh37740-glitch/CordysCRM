package cn.cordys.common.event;

import cn.cordys.common.util.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Clock;
import java.util.List;
import java.util.UUID;

/**
 * Persists domain events into {@code crm_outbox_event} inside the caller's transaction
 * and relays them to Redis Streams after commit or via scheduled polling.
 */
@Slf4j
@Component
public class OutboxEventPublisher {

    public static final String MAIN_STREAM_KEY = "crm:events:domain";
    public static final String DLQ_STREAM_KEY = "crm:events:domain:dlq";
    private static final int DEFAULT_MAX_RETRIES = 3;
    private static final long DEFAULT_BASE_BACKOFF_MS = 1_000L;

    private final OutboxEventRepository repository;
    private final EventStreamTransport transport;
    private final Clock clock;
    private final long baseBackoffMs;

    @Autowired
    public OutboxEventPublisher(OutboxEventRepository repository, EventStreamTransport transport) {
        this(repository, transport, Clock.systemUTC(), DEFAULT_BASE_BACKOFF_MS);
    }

    public OutboxEventPublisher(OutboxEventRepository repository,
                                EventStreamTransport transport,
                                Clock clock,
                                long baseBackoffMs) {
        this.repository = repository;
        this.transport = transport;
        this.clock = clock;
        this.baseBackoffMs = Math.max(1L, baseBackoffMs);
    }

    public OutboxEvent publish(String eventType,
                               String aggregateType,
                               String aggregateId,
                               String organizationId,
                               Object payloadObject) {
        long now = clock.millis();
        String jsonPayload = payloadObject instanceof String s ? s : JSON.toJSONString(payloadObject);
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID().toString())
                .eventType(eventType)
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .organizationId(StringUtils.defaultIfBlank(organizationId, "default"))
                .payload(StringUtils.defaultIfBlank(jsonPayload, "{}"))
                .status(OutboxEventStatus.PENDING)
                .retryCount(0)
                .maxRetries(DEFAULT_MAX_RETRIES)
                .nextRetryTime(now)
                .createTime(now)
                .updateTime(now)
                .build();

        repository.insert(event);

        if (TransactionSynchronizationManager.isSynchronizationActive()
                && TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    relaySingle(event);
                }
            });
        } else {
            relaySingle(event);
        }

        return event;
    }

    public int relayDuePendingEvents(int batchSize) {
        long now = clock.millis();
        List<OutboxEvent> pending = repository.findDuePendingEvents(now, batchSize);
        int published = 0;
        for (OutboxEvent event : pending) {
            if (relaySingle(event)) {
                published++;
            }
        }
        return published;
    }

    public boolean relaySingle(OutboxEvent event) {
        long now = clock.millis();
        try {
            String messageId = transport.publish(MAIN_STREAM_KEY, event);
            event.setStreamMessageId(messageId);
            event.setStatus(OutboxEventStatus.PUBLISHED);
            event.setUpdateTime(now);
            repository.markPublished(event.getId(), messageId, now);
            return true;
        } catch (Exception ex) {
            int nextRetry = event.getRetryCount() + 1;
            String err = truncateError(ex.getMessage());
            event.setRetryCount(nextRetry);
            event.setLastError(err);
            event.setUpdateTime(now);
            if (nextRetry >= event.getMaxRetries()) {
                event.setStatus(OutboxEventStatus.DEAD);
                repository.markDead(event.getId(), nextRetry, err, now);
                safeSendToDlq(event, err);
                log.error("Outbox event {} marked DEAD after relay failure: {}", event.getId(), err);
            } else {
                long backoff = computeBackoffMs(baseBackoffMs, nextRetry);
                long nextRetryTime = now + backoff;
                event.setStatus(OutboxEventStatus.PENDING);
                event.setNextRetryTime(nextRetryTime);
                repository.markRetryPending(event.getId(), nextRetry, nextRetryTime, err, now);
                log.warn("Outbox event {} relay failed (attempt {}), retry at {}: {}",
                        event.getId(), nextRetry, nextRetryTime, err);
            }
            return false;
        }
    }

    static long computeBackoffMs(long baseMs, int retryAttempt) {
        int shift = Math.min(Math.max(retryAttempt - 1, 0), 6);
        return baseMs * (1L << shift);
    }

    static String truncateError(String message) {
        if (message == null) {
            return "unknown error";
        }
        return message.length() <= 480 ? message : message.substring(0, 480);
    }

    private void safeSendToDlq(OutboxEvent event, String error) {
        try {
            transport.publishToDlq(DLQ_STREAM_KEY, event, error);
        } catch (Exception dlqEx) {
            log.warn("Failed to publish DEAD outbox event {} to DLQ: {}", event.getId(), dlqEx.getMessage());
        }
    }
}
