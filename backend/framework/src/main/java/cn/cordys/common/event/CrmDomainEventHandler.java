package cn.cordys.common.event;

/**
 * Handler SPI for domain events delivered through the outbox event bus.
 */
public interface CrmDomainEventHandler {

    /**
     * Event type handled by this component, or {@code "*"} for wildcard audit listeners.
     */
    String supportedEventType();

    void handle(OutboxEvent event);
}
