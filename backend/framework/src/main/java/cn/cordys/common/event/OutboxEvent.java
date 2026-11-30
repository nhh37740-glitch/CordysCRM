package cn.cordys.common.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Persistent domain event record stored in {@code crm_outbox_event}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OutboxEvent {
    private String id;
    private String eventType;
    private String aggregateType;
    private String aggregateId;
    private String organizationId;
    private String payload;
    private OutboxEventStatus status;
    private int retryCount;
    private int maxRetries;
    private long nextRetryTime;
    private String streamMessageId;
    private String lastError;
    private long createTime;
    private long updateTime;
}
