package cn.cordys.common.event;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Enables background outbox relay compensation and Redis Stream consumption.
 */
@Slf4j
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "crm.outbox.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxSchedulerConfig {

    private final OutboxEventPublisher publisher;
    private final OutboxEventConsumer consumer;

    public OutboxSchedulerConfig(OutboxEventPublisher publisher, OutboxEventConsumer consumer) {
        this.publisher = publisher;
        this.consumer = consumer;
    }

    @Scheduled(fixedDelayString = "${crm.outbox.relay-delay-ms:5000}")
    public void relayPendingEvents() {
        try {
            publisher.relayDuePendingEvents(50);
        } catch (Exception e) {
            log.warn("Outbox relay cycle failed: {}", e.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${crm.outbox.consume-delay-ms:2000}")
    public void consumeDomainEvents() {
        try {
            consumer.pollAndProcess(50);
        } catch (Exception e) {
            log.warn("Outbox stream consume cycle failed: {}", e.getMessage());
        }
    }
}
