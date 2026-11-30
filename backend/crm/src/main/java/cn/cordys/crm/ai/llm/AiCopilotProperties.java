package cn.cordys.crm.ai.llm;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Externalized configuration for CRM AI Sales Copilot and OpenRouter routing.
 */
@Data
@Component
@ConfigurationProperties(prefix = "crm.ai")
public class AiCopilotProperties {
    private boolean enabled = true;
    private String baseUrl = "https://openrouter.ai/api/v1";
    private String apiKey = "";
    private String primaryModel = "baidu/ernie-5.5-flash-preview:free";
    private List<String> fallbackModels = List.of("openrouter/free", "nvidia/nemotron-3.5-lightning:free");
    private int timeoutSeconds = 25;
    private int failureThreshold = 2;
    private long openDurationSeconds = 60;
    private long dailyOrgTokenLimit = 200_000L;
}
