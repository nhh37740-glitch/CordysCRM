package cn.cordys.crm.ai.audit;

import cn.cordys.crm.ai.dto.AiAuditSummaryResponse;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * JDBC implementation of {@link AiAuditRepository}.
 */
@Repository
public class JdbcAiAuditRepository implements AiAuditRepository {

    private final JdbcTemplate jdbcTemplate;

    public JdbcAiAuditRepository(ObjectProvider<JdbcTemplate> jdbcTemplateProvider) {
        this.jdbcTemplate = jdbcTemplateProvider.getIfAvailable();
    }

    @Override
    public void insert(AiAuditLog auditLog) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                """
                INSERT INTO crm_ai_audit_log (
                    id, organization_id, user_id, scenario, model_requested, model_used,
                    fallback_triggered, prompt_tokens, completion_tokens, total_tokens,
                    latency_ms, status, error_message, create_time
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                auditLog.getId(),
                auditLog.getOrganizationId(),
                auditLog.getUserId(),
                auditLog.getScenario(),
                auditLog.getModelRequested(),
                auditLog.getModelUsed(),
                auditLog.isFallbackTriggered() ? 1 : 0,
                auditLog.getPromptTokens(),
                auditLog.getCompletionTokens(),
                auditLog.getTotalTokens(),
                auditLog.getLatencyMs(),
                auditLog.getStatus(),
                auditLog.getErrorMessage(),
                auditLog.getCreateTime()
        );
    }

    @Override
    public long sumDailyTokens(String organizationId, long dayStartMillis) {
        if (jdbcTemplate == null) {
            return 0L;
        }
        Long sum = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(total_tokens), 0) FROM crm_ai_audit_log WHERE organization_id = ? AND create_time >= ?",
                Long.class,
                organizationId,
                dayStartMillis
        );
        return sum == null ? 0L : sum;
    }

    @Override
    public AiAuditSummaryResponse summarizeByOrg(String organizationId, long sinceMillis) {
        if (jdbcTemplate == null) {
            return new AiAuditSummaryResponse(0L, 0L, 0L, 0.0, java.util.Map.of());
        }
        return jdbcTemplate.queryForObject(
                """
                SELECT
                    COUNT(*) AS total_calls,
                    COALESCE(SUM(fallback_triggered), 0) AS fallback_calls,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(AVG(latency_ms), 0) AS avg_latency
                FROM crm_ai_audit_log
                WHERE organization_id = ? AND create_time >= ?
                """,
                (rs, rowNum) -> new AiAuditSummaryResponse(
                        rs.getLong("total_calls"),
                        rs.getLong("fallback_calls"),
                        rs.getLong("total_tokens"),
                        rs.getDouble("avg_latency"),
                        java.util.Map.of()
                ),
                organizationId,
                sinceMillis
        );
    }
}
