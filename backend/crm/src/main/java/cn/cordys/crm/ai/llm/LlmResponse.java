package cn.cordys.crm.ai.llm;

/**
 * Provider-agnostic LLM chat completion response with token and latency metrics.
 */
public record LlmResponse(
        String content,
        String modelUsed,
        int promptTokens,
        int completionTokens,
        int totalTokens,
        long latencyMs
) {
}
