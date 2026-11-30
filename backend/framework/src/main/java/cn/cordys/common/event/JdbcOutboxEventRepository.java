package cn.cordys.common.event;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

/**
 * JDBC-backed repository participating in caller Spring transactions via {@link JdbcTemplate}.
 */
@Repository
public class JdbcOutboxEventRepository implements OutboxEventRepository {

    private static final RowMapper<OutboxEvent> ROW_MAPPER = (rs, rowNum) -> OutboxEvent.builder()
            .id(rs.getString("id"))
            .eventType(rs.getString("event_type"))
            .aggregateType(rs.getString("aggregate_type"))
            .aggregateId(rs.getString("aggregate_id"))
            .organizationId(rs.getString("organization_id"))
            .payload(rs.getString("payload"))
            .status(OutboxEventStatus.valueOf(rs.getString("status")))
            .retryCount(rs.getInt("retry_count"))
            .maxRetries(rs.getInt("max_retries"))
            .nextRetryTime(rs.getLong("next_retry_time"))
            .streamMessageId(rs.getString("stream_message_id"))
            .lastError(rs.getString("last_error"))
            .createTime(rs.getLong("create_time"))
            .updateTime(rs.getLong("update_time"))
            .build();

    private final JdbcTemplate jdbcTemplate;

    public JdbcOutboxEventRepository(ObjectProvider<JdbcTemplate> jdbcTemplateProvider) {
        this.jdbcTemplate = jdbcTemplateProvider.getIfAvailable();
    }

    @Override
    public void insert(OutboxEvent event) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                """
                INSERT INTO crm_outbox_event (
                    id, event_type, aggregate_type, aggregate_id, organization_id,
                    payload, status, retry_count, max_retries, next_retry_time,
                    stream_message_id, last_error, create_time, update_time
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                event.getId(),
                event.getEventType(),
                event.getAggregateType(),
                event.getAggregateId(),
                event.getOrganizationId(),
                event.getPayload(),
                event.getStatus().name(),
                event.getRetryCount(),
                event.getMaxRetries(),
                event.getNextRetryTime(),
                event.getStreamMessageId(),
                event.getLastError(),
                event.getCreateTime(),
                event.getUpdateTime()
        );
    }

    @Override
    public Optional<OutboxEvent> findById(String id) {
        if (jdbcTemplate == null) {
            return Optional.empty();
        }
        List<OutboxEvent> rows = jdbcTemplate.query(
                "SELECT * FROM crm_outbox_event WHERE id = ?",
                ROW_MAPPER,
                id
        );
        return rows.stream().findFirst();
    }

    @Override
    public List<OutboxEvent> findDuePendingEvents(long nowMillis, int limit) {
        if (jdbcTemplate == null) {
            return List.of();
        }
        return jdbcTemplate.query(
                """
                SELECT * FROM crm_outbox_event
                WHERE status = 'PENDING' AND next_retry_time <= ?
                ORDER BY create_time ASC
                LIMIT ?
                """,
                ROW_MAPPER,
                nowMillis,
                Math.max(1, limit)
        );
    }

    @Override
    public void markPublished(String id, String streamMessageId, long updateTime) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                "UPDATE crm_outbox_event SET status = 'PUBLISHED', stream_message_id = ?, update_time = ? WHERE id = ?",
                streamMessageId,
                updateTime,
                id
        );
    }

    @Override
    public void markConsumed(String id, long updateTime) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                "UPDATE crm_outbox_event SET status = 'CONSUMED', update_time = ? WHERE id = ?",
                updateTime,
                id
        );
    }

    @Override
    public void markRetryPending(String id, int retryCount, long nextRetryTime, String lastError, long updateTime) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                """
                UPDATE crm_outbox_event
                SET status = 'PENDING', retry_count = ?, next_retry_time = ?, last_error = ?, update_time = ?
                WHERE id = ?
                """,
                retryCount,
                nextRetryTime,
                lastError,
                updateTime,
                id
        );
    }

    @Override
    public void markDead(String id, int retryCount, String lastError, long updateTime) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                """
                UPDATE crm_outbox_event
                SET status = 'DEAD', retry_count = ?, last_error = ?, update_time = ?
                WHERE id = ?
                """,
                retryCount,
                lastError,
                updateTime,
                id
        );
    }
}
