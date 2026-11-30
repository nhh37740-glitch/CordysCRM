package cn.cordys.crm.ai.llm;

/**
 * Provider-agnostic LLM chat completion request.
 */
public record LlmRequest(
        String model,
        String systemPrompt,
        String userPrompt,
        int maxTokens,
        double temperature
) {
}
