package cn.cordys.crm.system.event;

import cn.cordys.common.event.CrmDomainEventHandler;
import cn.cordys.common.event.OutboxEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Default audit listener consuming all CRM domain events delivered through Redis Streams.
 */
@Slf4j
@Component
public class AuditTrailDomainEventHandler implements CrmDomainEventHandler {

    private final AtomicLong processedCount = new AtomicLong();

    @Override
    public String supportedEventType() {
        return "*";
    }

    @Override
    public void handle(OutboxEvent event) {
        long count = processedCount.incrementAndGet();
        log.info("Consumed CRM domain event [type={}, aggregate={}:{}, org={}, id={}, total={}]",
                event.getEventType(),
                event.getAggregateType(),
                event.getAggregateId(),
                event.getOrganizationId(),
                event.getId(),
                count);
    }

    public long getProcessedCount() {
        return processedCount.get();
    }
}
