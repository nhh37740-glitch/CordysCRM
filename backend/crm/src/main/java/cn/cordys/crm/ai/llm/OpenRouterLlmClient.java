package cn.cordys.crm.ai.llm;

import cn.cordys.common.util.JSON;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * JDK 21 HttpClient implementation calling OpenRouter (OpenAI-compatible) chat completions.
 */
@Component
public class OpenRouterLlmClient implements LlmClient {

    private final AiCopilotProperties properties;
    private final HttpClient httpClient;

    public OpenRouterLlmClient(AiCopilotProperties properties) {
        this.properties = properties;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    @Override
    public LlmResponse chat(LlmRequest request) {
        if (!properties.isEnabled()) {
            throw new IllegalStateException("CRM AI Copilot is disabled");
        }
        if (StringUtils.isBlank(properties.getApiKey())) {
            throw new IllegalStateException("OPENROUTER_API_KEY not configured");
        }

        String baseUrl = StringUtils.removeEnd(properties.getBaseUrl().trim(), "/");
        String endpoint = baseUrl + "/chat/completions";

        Map<String, Object> payload = Map.of(
                "model", request.model(),
                "messages", List.of(
                        Map.of("role", "system", "content", request.systemPrompt()),
                        Map.of("role", "user", "content", request.userPrompt())
                ),
                "max_tokens", request.maxTokens(),
                "temperature", request.temperature()
        );

        long startMs = System.currentTimeMillis();
        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofSeconds(Math.max(5, properties.getTimeoutSeconds())))
                .header("Authorization", "Bearer " + properties.getApiKey().trim())
                .header("Content-Type", "application/json")
                .header("HTTP-Referer", "https://github.com/nhh37740-glitch/CordysCRM")
                .header("X-Title", "CordysCRM-AI-Copilot")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.toJSONString(payload)))
                .build();

        HttpResponse<String> response;
        try {
            response = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during OpenRouter call", e);
        } catch (IOException e) {
            throw new IllegalStateException("OpenRouter I/O error: " + e.getMessage(), e);
        }

        long latencyMs = System.currentTimeMillis() - startMs;
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("OpenRouter HTTP " + response.statusCode() + ": "
                    + StringUtils.abbreviate(response.body(), 200));
        }

        return parseResponse(response.body(), request.model(), latencyMs);
    }

    @SuppressWarnings("unchecked")
    private LlmResponse parseResponse(String body, String requestedModel, long latencyMs) {
        Map<String, Object> root = JSON.parseMap(body);
        String modelUsed = root.get("model") != null ? String.valueOf(root.get("model")) : requestedModel;

        String content = "";
        Object choicesObj = root.get("choices");
        if (choicesObj instanceof List<?> choices && !choices.isEmpty() && choices.getFirst() instanceof Map<?, ?> first) {
            Object msgObj = first.get("message");
            if (msgObj instanceof Map<?, ?> msg) {
                Object c = msg.get("content");
                if (c != null && StringUtils.isNotBlank(String.valueOf(c))) {
                    content = String.valueOf(c);
                } else if (msg.get("reasoning") != null) {
                    content = String.valueOf(msg.get("reasoning"));
                }
            }
        }
        if (StringUtils.isBlank(content)) {
            throw new IllegalStateException("OpenRouter returned empty content for model " + requestedModel);
        }

        int promptTokens = 0;
        int completionTokens = 0;
        int totalTokens = 0;
        Object usageObj = root.get("usage");
        if (usageObj instanceof Map<?, ?> usage) {
            promptTokens = intVal(usage.get("prompt_tokens"));
            completionTokens = intVal(usage.get("completion_tokens"));
            totalTokens = intVal(usage.get("total_tokens"));
            if (totalTokens == 0) {
                totalTokens = promptTokens + completionTokens;
            }
        }

        return new LlmResponse(content, modelUsed, promptTokens, completionTokens, totalTokens, latencyMs);
    }

    private static int intVal(Object obj) {
        if (obj instanceof Number n) {
            return n.intValue();
        }
        try {
            return obj == null ? 0 : Integer.parseInt(String.valueOf(obj));
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }
}
