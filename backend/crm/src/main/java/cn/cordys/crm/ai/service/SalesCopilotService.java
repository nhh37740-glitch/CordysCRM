package cn.cordys.crm.ai.service;

import cn.cordys.common.exception.GenericException;
import cn.cordys.common.response.result.CrmHttpResultCode;
import cn.cordys.common.util.JSON;
import cn.cordys.crm.ai.audit.AiAuditLog;
import cn.cordys.crm.ai.audit.AiAuditRepository;
import cn.cordys.crm.ai.dto.AiAuditSummaryResponse;
import cn.cordys.crm.ai.dto.FollowUpAnalysisResult;
import cn.cordys.crm.ai.dto.FollowUpAnalyzeRequest;
import cn.cordys.crm.ai.dto.KnowledgeUpsertRequest;
import cn.cordys.crm.ai.llm.AiCopilotProperties;
import cn.cordys.crm.ai.llm.ModelCircuitBreaker;
import cn.cordys.crm.ai.llm.ResilientModelRouter;
import cn.cordys.crm.ai.rag.HybridRagRetriever;
import cn.cordys.crm.ai.rag.KnowledgeDocRepository;
import cn.cordys.crm.ai.rag.KnowledgeDocument;
import cn.cordys.crm.ai.rag.RetrievedSnippet;
import cn.cordys.crm.ai.rag.TextEmbeddingVectorizer;
import cn.cordys.crm.follow.domain.FollowUpRecord;
import cn.cordys.mybatis.BaseMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Core orchestrator for CRM AI Sales Copilot: daily token quota enforcement,
 * Hybrid RAG retrieval, resilient multi-model routing, audit logging, and virtual-thread SSE streaming.
 */
@Slf4j
@Service
public class SalesCopilotService {

    private static final String SYSTEM_PROMPT = """
            你是企业级 B 端 CRM 销售分析专家。请根据跟进记录和检索到的历史赢单/输单参考案例，输出严格合法的 JSON 对象（不要输出 Markdown 代码块之外的多余解释），字段固定为：
            {
              "customerPainPoints": ["痛点1", "痛点2"],
              "budgetSignal": "预算信号",
              "decisionMaker": "决策链判断",
              "churnRiskLevel": "LOW|MEDIUM|HIGH",
              "churnRiskScore": 0到100整数,
              "nextBestActions": ["下一步动作1", "下一步动作2"],
              "recommendedScript": "一段可直接发送客户的跟进话术"
            }
            """;

    private static final ExecutorService VIRTUAL_EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();

    private final HybridRagRetriever hybridRagRetriever;
    private final KnowledgeDocRepository knowledgeDocRepository;
    private final TextEmbeddingVectorizer vectorizer;
    private final ResilientModelRouter modelRouter;
    private final ModelCircuitBreaker circuitBreaker;
    private final AiAuditRepository auditRepository;
    private final AiCopilotProperties properties;
    private final BaseMapper<FollowUpRecord> followUpRecordMapper;
    private final Clock clock;

    @Autowired
    public SalesCopilotService(HybridRagRetriever hybridRagRetriever,
                               KnowledgeDocRepository knowledgeDocRepository,
                               TextEmbeddingVectorizer vectorizer,
                               ResilientModelRouter modelRouter,
                               ModelCircuitBreaker circuitBreaker,
                               AiAuditRepository auditRepository,
                               AiCopilotProperties properties,
                               ObjectProvider<BaseMapper<FollowUpRecord>> followUpRecordMapperProvider) {
        this(
                hybridRagRetriever,
                knowledgeDocRepository,
                vectorizer,
                modelRouter,
                circuitBreaker,
                auditRepository,
                properties,
                followUpRecordMapperProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public SalesCopilotService(HybridRagRetriever hybridRagRetriever,
                               KnowledgeDocRepository knowledgeDocRepository,
                               TextEmbeddingVectorizer vectorizer,
                               ResilientModelRouter modelRouter,
                               ModelCircuitBreaker circuitBreaker,
                               AiAuditRepository auditRepository,
                               AiCopilotProperties properties,
                               BaseMapper<FollowUpRecord> followUpRecordMapper,
                               Clock clock) {
        this.hybridRagRetriever = hybridRagRetriever;
        this.knowledgeDocRepository = knowledgeDocRepository;
        this.vectorizer = vectorizer;
        this.modelRouter = modelRouter;
        this.circuitBreaker = circuitBreaker;
        this.auditRepository = auditRepository;
        this.properties = properties;
        this.followUpRecordMapper = followUpRecordMapper;
        this.clock = clock;
    }

    public FollowUpAnalysisResult analyzeFollowUp(FollowUpAnalyzeRequest request, String orgId, String userId) {
        String effectiveOrg = StringUtils.defaultIfBlank(orgId, "default");
        String effectiveUser = StringUtils.defaultIfBlank(userId, "anon");
        enforceDailyTokenQuota(effectiveOrg);

        String content = resolveFollowUpContent(request);
        int topK = request.getTopK() == null ? 3 : Math.min(Math.max(request.getTopK(), 1), 10);
        List<RetrievedSnippet> references = hybridRagRetriever.retrieve(effectiveOrg, content, topK);

        return executeLlmAndAudit(content, references, effectiveOrg, effectiveUser);
    }

    public SseEmitter streamAnalyzeFollowUp(FollowUpAnalyzeRequest request, String orgId, String userId) {
        SseEmitter emitter = new SseEmitter(60_000L);
        String effectiveOrg = StringUtils.defaultIfBlank(orgId, "default");
        String effectiveUser = StringUtils.defaultIfBlank(userId, "anon");

        VIRTUAL_EXECUTOR.submit(() -> {
            try {
                enforceDailyTokenQuota(effectiveOrg);
                String content = resolveFollowUpContent(request);
                int topK = request.getTopK() == null ? 3 : Math.min(Math.max(request.getTopK(), 1), 10);

                List<RetrievedSnippet> references = hybridRagRetriever.retrieve(effectiveOrg, content, topK);
                emitter.send(SseEmitter.event().name("stage").data(Map.of(
                        "stage", "rag_completed",
                        "referenceCount", references.size()
                )));

                FollowUpAnalysisResult result = executeLlmAndAudit(content, references, effectiveOrg, effectiveUser);
                emitter.send(SseEmitter.event().name("stage").data(Map.of(
                        "stage", "llm_completed",
                        "modelUsed", result.getModelUsed(),
                        "fallbackTriggered", result.isFallbackTriggered()
                )));
                emitter.send(SseEmitter.event().name("result").data(result));
                emitter.send(SseEmitter.event().name("done").data("[DONE]"));
                emitter.complete();
            } catch (Exception ex) {
                log.warn("SSE follow-up analysis failed: {}", ex.getMessage());
                try {
                    emitter.send(SseEmitter.event().name("error").data(Map.of("message", ex.getMessage())));
                } catch (Exception ignored) {
                    // Client disconnected
                }
                emitter.completeWithError(ex);
            }
        });
        return emitter;
    }

    public KnowledgeDocument upsertKnowledge(KnowledgeUpsertRequest request, String orgId) {
        String effectiveOrg = StringUtils.defaultIfBlank(orgId, "default");
        long now = clock.millis();
        String id = StringUtils.defaultIfBlank(request.getId(), "kb-" + UUID.randomUUID());
        float[] embedding = vectorizer.embed(request.getTitle() + " " + StringUtils.defaultString(request.getKeywords()) + " " + request.getContent());

        KnowledgeDocument doc = KnowledgeDocument.builder()
                .id(id)
                .organizationId(effectiveOrg)
                .sourceType(StringUtils.defaultIfBlank(request.getSourceType(), "PLAYBOOK"))
                .sourceId(request.getSourceId())
                .title(request.getTitle().trim())
                .content(request.getContent().trim())
                .keywords(request.getKeywords())
                .embeddingJson(vectorizer.toJson(embedding))
                .createTime(now)
                .updateTime(now)
                .build();
        knowledgeDocRepository.upsert(doc);
        return doc;
    }

    public List<RetrievedSnippet> searchKnowledge(String orgId, String query, int topK) {
        return hybridRagRetriever.retrieve(StringUtils.defaultIfBlank(orgId, "default"), query, Math.min(Math.max(topK, 1), 10));
    }

    public AiAuditSummaryResponse getAuditSummary(String orgId, int days) {
        String effectiveOrg = StringUtils.defaultIfBlank(orgId, "default");
        long since = clock.millis() - Math.max(1, days) * 86_400_000L;
        AiAuditSummaryResponse base = auditRepository.summarizeByOrg(effectiveOrg, since);
        return new AiAuditSummaryResponse(
                base.totalCalls(),
                base.fallbackCalls(),
                base.totalTokens(),
                base.avgLatencyMs(),
                circuitBreaker.snapshotStates()
        );
    }

    private FollowUpAnalysisResult executeLlmAndAudit(String content,
                                                      List<RetrievedSnippet> references,
                                                      String orgId,
                                                      String userId) {
        String prompt = buildUserPrompt(content, references);
        ResilientModelRouter.RoutedLlmResult routed = modelRouter.route(SYSTEM_PROMPT, prompt, 600, 0.2);

        FollowUpAnalysisResult result = parseStructuredResult(routed, content, references);
        String status = routed.degraded() ? "DEGRADED" : "SUCCESS";

        auditRepository.insert(AiAuditLog.builder()
                .id(UUID.randomUUID().toString())
                .organizationId(orgId)
                .userId(userId)
                .scenario("FOLLOW_UP_ANALYSIS")
                .modelRequested(routed.primaryModelRequested())
                .modelUsed(routed.response().modelUsed())
                .fallbackTriggered(routed.fallbackTriggered())
                .promptTokens(routed.response().promptTokens())
                .completionTokens(routed.response().completionTokens())
                .totalTokens(routed.response().totalTokens())
                .latencyMs(routed.response().latencyMs())
                .status(status)
                .createTime(clock.millis())
                .build());

        return result;
    }

    private void enforceDailyTokenQuota(String orgId) {
        long limit = properties.getDailyOrgTokenLimit();
        if (limit <= 0) {
            return;
        }
        long dayStartMillis = LocalDate.now(clock.withZone(ZoneOffset.UTC))
                .atStartOfDay(ZoneOffset.UTC)
                .toInstant()
                .toEpochMilli();
        long used = auditRepository.sumDailyTokens(orgId, dayStartMillis);
        if (used >= limit) {
            throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED, "Organization daily AI token quota exceeded");
        }
    }

    private String resolveFollowUpContent(FollowUpAnalyzeRequest request) {
        if (StringUtils.isNotBlank(request.getContent())) {
            return request.getContent().trim();
        }
        if (StringUtils.isNotBlank(request.getFollowUpRecordId()) && followUpRecordMapper != null) {
            FollowUpRecord record = followUpRecordMapper.selectByPrimaryKey(request.getFollowUpRecordId());
            if (record != null && StringUtils.isNotBlank(record.getContent())) {
                return record.getContent().trim();
            }
        }
        throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED, "Follow-up content must not be blank");
    }

    private static String buildUserPrompt(String content, List<RetrievedSnippet> references) {
        StringBuilder sb = new StringBuilder();
        sb.append("【当前跟进记录】\n").append(content).append("\n\n【历史相似案例与话术参考】\n");
        if (references.isEmpty()) {
            sb.append("暂无历史参考。\n");
        } else {
            for (int i = 0; i < references.size(); i++) {
                RetrievedSnippet ref = references.get(i);
                sb.append(i + 1).append(". [").append(ref.sourceType()).append("] ")
                        .append(ref.title()).append("：").append(ref.snippet()).append("\n");
            }
        }
        return sb.toString();
    }

    @SuppressWarnings("unchecked")
    private FollowUpAnalysisResult parseStructuredResult(ResilientModelRouter.RoutedLlmResult routed,
                                                         String content,
                                                         List<RetrievedSnippet> references) {
        String rawJson = stripMarkdownCodeFence(routed.response().content());
        Map<String, Object> parsed;
        try {
            parsed = JSON.parseMap(rawJson);
        } catch (Exception ex) {
            log.warn("Failed to parse JSON from model {}, falling back to deterministic extractor: {}",
                    routed.response().modelUsed(), ex.getMessage());
            parsed = JSON.parseMap(ResilientModelRouter.buildLocalFallbackResponse(content, routed.response().latencyMs()).content());
        }

        return FollowUpAnalysisResult.builder()
                .customerPainPoints(toStringList(parsed.get("customerPainPoints")))
                .budgetSignal(str(parsed.get("budgetSignal"), "待进一步确认"))
                .decisionMaker(str(parsed.get("decisionMaker"), "待进一步确认"))
                .churnRiskLevel(str(parsed.get("churnRiskLevel"), "MEDIUM"))
                .churnRiskScore(toInt(parsed.get("churnRiskScore"), 50))
                .nextBestActions(toStringList(parsed.get("nextBestActions")))
                .recommendedScript(str(parsed.get("recommendedScript"), ""))
                .references(references)
                .modelRequested(routed.primaryModelRequested())
                .modelUsed(routed.response().modelUsed())
                .fallbackTriggered(routed.fallbackTriggered())
                .degraded(routed.degraded())
                .totalTokens(routed.response().totalTokens())
                .latencyMs(routed.response().latencyMs())
                .build();
    }

    static String stripMarkdownCodeFence(String raw) {
        if (raw == null) {
            return "{}";
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("```")) {
            int firstNewline = trimmed.indexOf('\n');
            if (firstNewline > 0) {
                trimmed = trimmed.substring(firstNewline + 1);
            }
            if (trimmed.endsWith("```")) {
                trimmed = trimmed.substring(0, trimmed.length() - 3);
            }
        }
        int firstBrace = trimmed.indexOf('{');
        int lastBrace = trimmed.lastIndexOf('}');
        if (firstBrace >= 0 && lastBrace > firstBrace) {
            return trimmed.substring(firstBrace, lastBrace + 1);
        }
        return trimmed.trim();
    }

    private static List<String> toStringList(Object obj) {
        if (!(obj instanceof List<?> list)) {
            return List.of();
        }
        List<String> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (item != null && StringUtils.isNotBlank(String.valueOf(item))) {
                out.add(String.valueOf(item));
            }
        }
        return out;
    }

    private static String str(Object obj, String fallback) {
        return obj == null || StringUtils.isBlank(String.valueOf(obj)) ? fallback : String.valueOf(obj);
    }

    private static int toInt(Object obj, int fallback) {
        if (obj instanceof Number n) {
            return n.intValue();
        }
        try {
            return obj == null ? fallback : Integer.parseInt(String.valueOf(obj));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
