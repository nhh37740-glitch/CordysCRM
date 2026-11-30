package cn.cordys.crm.ai.dto;

import java.util.Map;

/**
 * Aggregated AI invocation and circuit-breaker metrics for an organization.
 */
public record AiAuditSummaryResponse(
        long totalCalls,
        long fallbackCalls,
        long totalTokens,
        double avgLatencyMs,
        Map<String, String> circuitBreakerStates
) {
}
