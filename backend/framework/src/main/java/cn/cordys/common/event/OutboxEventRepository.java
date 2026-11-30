package cn.cordys.common.event;

import java.util.List;
import java.util.Optional;

/**
 * Persistence contract for {@code crm_outbox_event}.
 */
public interface OutboxEventRepository {

    void insert(OutboxEvent event);

    Optional<OutboxEvent> findById(String id);

    List<OutboxEvent> findDuePendingEvents(long nowMillis, int limit);

    void markPublished(String id, String streamMessageId, long updateTime);

    void markConsumed(String id, long updateTime);

    void markRetryPending(String id, int retryCount, long nextRetryTime, String lastError, long updateTime);

    void markDead(String id, int retryCount, String lastError, long updateTime);
}
