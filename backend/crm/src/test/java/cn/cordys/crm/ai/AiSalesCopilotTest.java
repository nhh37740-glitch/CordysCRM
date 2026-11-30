package cn.cordys.crm.ai;

import cn.cordys.common.event.CrmEventType;
import cn.cordys.common.event.OutboxEvent;
import cn.cordys.common.event.OutboxEventStatus;
import cn.cordys.common.exception.GenericException;
import cn.cordys.common.util.JSON;
import cn.cordys.crm.ai.audit.AiAuditLog;
import cn.cordys.crm.ai.audit.AiAuditRepository;
import cn.cordys.crm.ai.dto.AiAuditSummaryResponse;
import cn.cordys.crm.ai.dto.FollowUpAnalysisResult;
import cn.cordys.crm.ai.dto.FollowUpAnalyzeRequest;
import cn.cordys.crm.ai.dto.KnowledgeUpsertRequest;
import cn.cordys.crm.ai.llm.AiCopilotProperties;
import cn.cordys.crm.ai.llm.LlmClient;
import cn.cordys.crm.ai.llm.LlmResponse;
import cn.cordys.crm.ai.llm.ModelCircuitBreaker;
import cn.cordys.crm.ai.llm.ResilientModelRouter;
import cn.cordys.crm.ai.rag.FollowUpRagIndexEventHandler;
import cn.cordys.crm.ai.rag.HybridRagRetriever;
import cn.cordys.crm.ai.rag.KnowledgeDocRepository;
import cn.cordys.crm.ai.rag.KnowledgeDocument;
import cn.cordys.crm.ai.rag.RetrievedSnippet;
import cn.cordys.crm.ai.rag.TextEmbeddingVectorizer;
import cn.cordys.crm.ai.service.SalesCopilotService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AiSalesCopilotTest {

    @Test
    void hybridRagRrfRanksCombinedLexicalAndVectorMatchesHighest() {
        InMemoryKnowledgeRepo repo = new InMemoryKnowledgeRepo();
        TextEmbeddingVectorizer vectorizer = new TextEmbeddingVectorizer();
        HybridRagRetriever retriever = new HybridRagRetriever(repo, vectorizer);

        repo.upsert(buildDoc("doc-win", "org-1", "WIN_CASE",
                "制造行业ERP预算审批与竞品替换赢单复盘",
                "客户关注私有化部署报价与ERP对接周期，通过分阶段POC打消竞品对比顾虑。",
                "ERP,报价,POC,竞品", vectorizer));
        repo.upsert(buildDoc("doc-other", "org-1", "PLAYBOOK",
                "标准SaaS线上开通指引",
                "适用于十人以下微型团队快速试用注册流程。",
                "试用,注册", vectorizer));

        List<RetrievedSnippet> hits = retriever.retrieve("org-1", "客户觉得报价偏高且在对比竞品，需要ERP私有化POC", 2);
        assertFalse(hits.isEmpty());
        assertEquals("doc-win", hits.getFirst().docId());
        assertTrue(hits.getFirst().rrfScore() > 0.0);
    }

    @Test
    void resilientRouterFailsOverOn429TripsCircuitBreakerAndRecoversAfterHalfOpen() {
        MutableClock clock = new MutableClock(10_000L);
        AiCopilotProperties props = new AiCopilotProperties();
        props.setPrimaryModel("baidu/ernie-5.5-flash-preview:free");
        props.setFallbackModels(List.of("openrouter/free"));
        props.setFailureThreshold(2);
        props.setOpenDurationSeconds(30);

        ModelCircuitBreaker breaker = new ModelCircuitBreaker(2, Duration.ofSeconds(30), clock);
        AtomicBoolean primaryRateLimited = new AtomicBoolean(true);
        AtomicInteger primaryAttempts = new AtomicInteger();

        LlmClient client = req -> {
            if (req.model().equals(props.getPrimaryModel())) {
                primaryAttempts.incrementAndGet();
                if (primaryRateLimited.get()) {
                    throw new IllegalStateException("OpenRouter HTTP 429: Too Many Requests");
                }
                return new LlmResponse("{\"churnRiskLevel\":\"LOW\",\"churnRiskScore\":20}", req.model(), 50, 30, 80, 120);
            }
            return new LlmResponse("{\"churnRiskLevel\":\"MEDIUM\",\"churnRiskScore\":55}", "particle-ai/particle-1:free", 60, 40, 100, 180);
        };

        ResilientModelRouter router = new ResilientModelRouter(client, breaker, props);

        // Call 1 & 2: primary fails twice -> breaker trips OPEN, fallback succeeds
        ResilientModelRouter.RoutedLlmResult r1 = router.route("sys", "user", 300, 0.2);
        assertTrue(r1.fallbackTriggered());
        assertFalse(r1.degraded());
        assertEquals(ModelCircuitBreaker.State.CLOSED, breaker.getState(props.getPrimaryModel()));

        ResilientModelRouter.RoutedLlmResult r2 = router.route("sys", "user", 300, 0.2);
        assertTrue(r2.fallbackTriggered());
        assertEquals(ModelCircuitBreaker.State.OPEN, breaker.getState(props.getPrimaryModel()));
        assertEquals(2, primaryAttempts.get());

        // Call 3 while OPEN: primary is skipped immediately without calling client
        ResilientModelRouter.RoutedLlmResult r3 = router.route("sys", "user", 300, 0.2);
        assertTrue(r3.fallbackTriggered());
        assertEquals(2, primaryAttempts.get());

        // Advance past 30s open window -> HALF_OPEN -> primary recovers -> CLOSED
        clock.advanceMillis(31_000L);
        primaryRateLimited.set(false);
        ResilientModelRouter.RoutedLlmResult r4 = router.route("sys", "user", 300, 0.2);
        assertFalse(r4.fallbackTriggered());
        assertEquals(3, primaryAttempts.get());
        assertEquals(ModelCircuitBreaker.State.CLOSED, breaker.getState(props.getPrimaryModel()));
    }

    @Test
    void salesCopilotExtractsStructuredAnalysisPersistsAuditAndEnforcesDailyTokenQuota() {
        MutableClock clock = new MutableClock(1_796_000_000_000L);
        InMemoryKnowledgeRepo kbRepo = new InMemoryKnowledgeRepo();
        InMemoryAuditRepo auditRepo = new InMemoryAuditRepo();
        TextEmbeddingVectorizer vectorizer = new TextEmbeddingVectorizer();
        HybridRagRetriever retriever = new HybridRagRetriever(kbRepo, vectorizer);

        AiCopilotProperties props = new AiCopilotProperties();
        props.setDailyOrgTokenLimit(150L);

        ModelCircuitBreaker breaker = new ModelCircuitBreaker(2, Duration.ofSeconds(60), clock);
        LlmClient mockLlm = req -> new LlmResponse(
                """
                ```json
                {
                  "customerPainPoints": ["报价超出当前预算", "需法务审批"],
                  "budgetSignal": "预算约20万以内",
                  "decisionMaker": "采购总监参与但需VP终批",
                  "churnRiskLevel": "MEDIUM",
                  "churnRiskScore": 58,
                  "nextBestActions": ["提供分期报价方案", "约见VP演示ROI"],
                  "recommendedScript": "我们可以先启动两周免费POC验证业务闭环。"
                }
                ```
                """,
                props.getPrimaryModel(),
                90,
                70,
                160,
                210
        );

        SalesCopilotService service = new SalesCopilotService(
                retriever,
                kbRepo,
                vectorizer,
                new ResilientModelRouter(mockLlm, breaker, props),
                breaker,
                auditRepo,
                props,
                null,
                clock
        );

        service.upsertKnowledge(new KnowledgeUpsertRequest(
                "kb-1", "WIN_CASE", null, "大客报价异议处理", "遇到预算偏紧时优先建议分期或POC", "预算,POC"), "org-1");

        FollowUpAnalysisResult result = service.analyzeFollowUp(
                new FollowUpAnalyzeRequest(null, "客户反馈20万预算偏紧且在走法务审批", 3), "org-1", "user-1");

        assertEquals("MEDIUM", result.getChurnRiskLevel());
        assertEquals(58, result.getChurnRiskScore());
        assertEquals(2, result.getCustomerPainPoints().size());
        assertEquals(160, result.getTotalTokens());
        assertFalse(result.isDegraded());
        assertEquals(1, auditRepo.logs.size());
        assertEquals(1, result.getReferences().size());

        // Quota limit is 150 and we already used 160 -> second call rejected
        assertThrows(GenericException.class, () ->
                service.analyzeFollowUp(new FollowUpAnalyzeRequest(null, "再次分析", 3), "org-1", "user-1"));
    }

    @Test
    void degradesToLocalRuleExtractorWhenAllRemoteModelsFail() {
        MutableClock clock = new MutableClock(50_000L);
        InMemoryKnowledgeRepo kbRepo = new InMemoryKnowledgeRepo();
        InMemoryAuditRepo auditRepo = new InMemoryAuditRepo();
        TextEmbeddingVectorizer vectorizer = new TextEmbeddingVectorizer();
        AiCopilotProperties props = new AiCopilotProperties();
        ModelCircuitBreaker breaker = new ModelCircuitBreaker(2, Duration.ofSeconds(60), clock);

        LlmClient failingClient = req -> {
            throw new IllegalStateException("network timeout");
        };

        SalesCopilotService service = new SalesCopilotService(
                new HybridRagRetriever(kbRepo, vectorizer),
                kbRepo,
                vectorizer,
                new ResilientModelRouter(failingClient, breaker, props),
                breaker,
                auditRepo,
                props,
                null,
                clock
        );

        FollowUpAnalysisResult result = service.analyzeFollowUp(
                new FollowUpAnalyzeRequest(null, "王总反馈竞品报价更低，采购计划可能推迟", 3), "org-1", "user-2");

        assertTrue(result.isFallbackTriggered());
        assertTrue(result.isDegraded());
        assertEquals(ResilientModelRouter.LOCAL_FALLBACK_MODEL, result.getModelUsed());
        assertEquals("HIGH", result.getChurnRiskLevel());
        assertEquals("DEGRADED", auditRepo.logs.getFirst().getStatus());
    }

    @Test
    void followUpCreatedDomainEventIndexesDocumentIntoKnowledgeBase() {
        InMemoryKnowledgeRepo kbRepo = new InMemoryKnowledgeRepo();
        TextEmbeddingVectorizer vectorizer = new TextEmbeddingVectorizer();
        FollowUpRagIndexEventHandler handler = new FollowUpRagIndexEventHandler(
                kbRepo, vectorizer, emptyProvider());

        OutboxEvent event = OutboxEvent.builder()
                .id("evt-1")
                .eventType(CrmEventType.FOLLOW_UP_RECORD_CREATED)
                .aggregateType("FOLLOW_UP_RECORD")
                .aggregateId("rec-99")
                .organizationId("org-1")
                .status(OutboxEventStatus.PUBLISHED)
                .payload(JSON.toJSONString(Map.of(
                        "recordId", "rec-99",
                        "customerId", "cust-88",
                        "content", "客户技术负责人确认需要私有化部署支持MySQL和Redis"
                )))
                .build();

        handler.handle(event);

        List<KnowledgeDocument> docs = kbRepo.findByOrganization("org-1", 10);
        assertEquals(1, docs.size());
        assertEquals("followup:rec-99", docs.getFirst().getId());
        assertTrue(docs.getFirst().getContent().contains("私有化部署"));
    }

    private static KnowledgeDocument buildDoc(String id, String orgId, String sourceType,
                                              String title, String content, String keywords,
                                              TextEmbeddingVectorizer vectorizer) {
        return KnowledgeDocument.builder()
                .id(id)
                .organizationId(orgId)
                .sourceType(sourceType)
                .title(title)
                .content(content)
                .keywords(keywords)
                .embeddingJson(vectorizer.toJson(vectorizer.embed(title + " " + keywords + " " + content)))
                .createTime(1L)
                .updateTime(1L)
                .build();
    }

    private static <T> ObjectProvider<T> emptyProvider() {
        return new ObjectProvider<>() {
            @Override
            public T getObject() {
                return null;
            }

            @Override
            public T getObject(Object... args) {
                return null;
            }

            @Override
            public T getIfAvailable() {
                return null;
            }

            @Override
            public T getIfUnique() {
                return null;
            }
        };
    }

    static class InMemoryKnowledgeRepo implements KnowledgeDocRepository {
        private final Map<String, KnowledgeDocument> docs = new ConcurrentHashMap<>();

        @Override
        public void upsert(KnowledgeDocument doc) {
            docs.put(doc.getId(), doc);
        }

        @Override
        public List<KnowledgeDocument> findByOrganization(String organizationId, int limit) {
            return docs.values().stream()
                    .filter(d -> organizationId.equals(d.getOrganizationId()))
                    .limit(limit)
                    .toList();
        }

        @Override
        public List<KnowledgeDocument> searchLexical(String organizationId, String query, int limit) {
            return findByOrganization(organizationId, limit);
        }
    }

    static class InMemoryAuditRepo implements AiAuditRepository {
        final List<AiAuditLog> logs = new ArrayList<>();

        @Override
        public void insert(AiAuditLog auditLog) {
            logs.add(auditLog);
        }

        @Override
        public long sumDailyTokens(String organizationId, long dayStartMillis) {
            return logs.stream()
                    .filter(l -> organizationId.equals(l.getOrganizationId()) && l.getCreateTime() >= dayStartMillis)
                    .mapToLong(AiAuditLog::getTotalTokens)
                    .sum();
        }

        @Override
        public AiAuditSummaryResponse summarizeByOrg(String organizationId, long sinceMillis) {
            List<AiAuditLog> matched = logs.stream()
                    .filter(l -> organizationId.equals(l.getOrganizationId()) && l.getCreateTime() >= sinceMillis)
                    .toList();
            long fallbacks = matched.stream().filter(AiAuditLog::isFallbackTriggered).count();
            long tokens = matched.stream().mapToLong(AiAuditLog::getTotalTokens).sum();
            double avg = matched.stream().mapToLong(AiAuditLog::getLatencyMs).average().orElse(0.0);
            return new AiAuditSummaryResponse(matched.size(), fallbacks, tokens, avg, Map.of());
        }
    }

    static class MutableClock extends Clock {
        private long millis;

        MutableClock(long millis) {
            this.millis = millis;
        }

        void advanceMillis(long delta) {
            this.millis += delta;
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis);
        }
    }
}
