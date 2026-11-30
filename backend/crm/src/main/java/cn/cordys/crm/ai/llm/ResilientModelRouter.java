package cn.cordys.crm.ai.llm;

import cn.cordys.common.util.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Routes LLM requests across primary + fallback free models with per-model circuit breaking
 * and deterministic local heuristic degradation when all remote models are unavailable.
 */
@Slf4j
@Component
public class ResilientModelRouter {

    public static final String LOCAL_FALLBACK_MODEL = "local-rule-fallback";

    private final LlmClient llmClient;
    private final ModelCircuitBreaker circuitBreaker;
    private final AiCopilotProperties properties;

    public ResilientModelRouter(LlmClient llmClient,
                                ModelCircuitBreaker circuitBreaker,
                                AiCopilotProperties properties) {
        this.llmClient = llmClient;
        this.circuitBreaker = circuitBreaker;
        this.properties = properties;
    }

    public RoutedLlmResult route(String systemPrompt, String userPrompt, int maxTokens, double temperature) {
        List<String> candidates = buildCandidateChain();
        String primaryModel = candidates.isEmpty() ? LOCAL_FALLBACK_MODEL : candidates.getFirst();
        long startMs = System.currentTimeMillis();

        for (int i = 0; i < candidates.size(); i++) {
            String candidate = candidates.get(i);
            if (!circuitBreaker.allowRequest(candidate)) {
                log.debug("Skipping model {} because circuit breaker is OPEN", candidate);
                continue;
            }
            try {
                LlmResponse response = llmClient.chat(new LlmRequest(
                        candidate, systemPrompt, userPrompt, maxTokens, temperature
                ));
                circuitBreaker.recordSuccess(candidate);
                return new RoutedLlmResult(response, primaryModel, i > 0, false);
            } catch (Exception ex) {
                circuitBreaker.recordFailure(candidate);
                log.warn("Model {} failed (circuit={}): {}", candidate, circuitBreaker.getState(candidate), ex.getMessage());
            }
        }

        long elapsedMs = System.currentTimeMillis() - startMs;
        LlmResponse degradedResponse = buildLocalFallbackResponse(userPrompt, elapsedMs);
        return new RoutedLlmResult(degradedResponse, primaryModel, true, true);
    }

    private List<String> buildCandidateChain() {
        Set<String> ordered = new LinkedHashSet<>();
        if (StringUtils.isNotBlank(properties.getPrimaryModel())) {
            ordered.add(properties.getPrimaryModel().trim());
        }
        if (properties.getFallbackModels() != null) {
            for (String m : properties.getFallbackModels()) {
                if (StringUtils.isNotBlank(m)) {
                    ordered.add(m.trim());
                }
            }
        }
        return new ArrayList<>(ordered);
    }

    public static LlmResponse buildLocalFallbackResponse(String userPrompt, long latencyMs) {
        String text = userPrompt == null ? "" : userPrompt;
        List<String> painPoints = new ArrayList<>();
        if (text.contains("价格") || text.contains("预算") || text.contains("报价")) {
            painPoints.add("客户对价格与预算区间高度敏感");
        }
        if (text.contains("审批") || text.contains("法务") || text.contains("流程")) {
            painPoints.add("内部审批或合规流程周期较长");
        }
        if (text.contains("竞品") || text.contains("对比") || text.contains("替代")) {
            painPoints.add("存在竞品比价与切换评估风险");
        }
        if (painPoints.isEmpty()) {
            painPoints.add("需进一步对齐核心业务痛点与上线时间表");
        }

        boolean highRisk = text.contains("竞品") || text.contains("暂缓") || text.contains("太贵") || text.contains("推迟");
        String riskLevel = highRisk ? "HIGH" : (painPoints.size() > 1 ? "MEDIUM" : "LOW");
        int riskScore = highRisk ? 78 : (painPoints.size() > 1 ? 52 : 25);
        String budgetSignal = (text.contains("预算") || text.contains("万")) ? "已提及预算范围，需确认最终审批额度" : "预算信息尚不明确";
        String decisionMaker = (text.contains("总") || text.contains("CTO") || text.contains("VP") || text.contains("总监"))
                ? "关键决策人已出现，需推进高层对齐"
                : "待确认最终拍板决策人";

        Map<String, Object> structured = Map.of(
                "customerPainPoints", painPoints,
                "budgetSignal", budgetSignal,
                "decisionMaker", decisionMaker,
                "churnRiskLevel", riskLevel,
                "churnRiskScore", riskScore,
                "nextBestActions", List.of(
                        "整理针对性 ROI 测算与分阶段报价方案",
                        "明确决策链审批节点并约定下次高层复盘时间"
                ),
                "recommendedScript", "理解您当前重点关注投入产出比与上线周期，我们可以先围绕核心场景安排一次轻量 POC 验证，再同步对齐具体报价与审批节奏。"
        );

        return new LlmResponse(JSON.toJSONString(structured), LOCAL_FALLBACK_MODEL, 0, 0, 0, latencyMs);
    }

    public record RoutedLlmResult(
            LlmResponse response,
            String primaryModelRequested,
            boolean fallbackTriggered,
            boolean degraded
    ) {
    }
}
