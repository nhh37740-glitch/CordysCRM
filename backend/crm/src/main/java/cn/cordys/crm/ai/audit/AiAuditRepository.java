package cn.cordys.crm.ai.audit;

import cn.cordys.crm.ai.dto.AiAuditSummaryResponse;

/**
 * Persistence contract for {@code crm_ai_audit_log}.
 */
public interface AiAuditRepository {

    void insert(AiAuditLog auditLog);

    long sumDailyTokens(String organizationId, long dayStartMillis);

    AiAuditSummaryResponse summarizeByOrg(String organizationId, long sinceMillis);
}
