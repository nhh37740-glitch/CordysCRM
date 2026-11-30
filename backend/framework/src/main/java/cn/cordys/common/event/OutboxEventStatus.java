package cn.cordys.common.event;

/**
 * Lifecycle states of a transactional outbox event.
 */
public enum OutboxEventStatus {
    PENDING,
    PUBLISHED,
    CONSUMED,
    DEAD
}
