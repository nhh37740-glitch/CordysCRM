package cn.cordys.crm.ai.llm;

/**
 * Abstraction over remote or test LLM completion providers.
 */
public interface LlmClient {

    LlmResponse chat(LlmRequest request);
}
