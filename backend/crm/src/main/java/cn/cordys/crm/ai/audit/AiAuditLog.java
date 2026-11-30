package cn.cordys.crm.ai.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Audit entity persisted in {@code crm_ai_audit_log}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AiAuditLog {
    private String id;
    private String organizationId;
    private String userId;
    private String scenario;
    private String modelRequested;
    private String modelUsed;
    private boolean fallbackTriggered;
    private int promptTokens;
    private int completionTokens;
    private int totalTokens;
    private long latencyMs;
    private String status;
    private String errorMessage;
    private long createTime;
}
