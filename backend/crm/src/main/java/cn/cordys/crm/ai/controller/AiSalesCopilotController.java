package cn.cordys.crm.ai.controller;

import cn.cordys.context.OrganizationContext;
import cn.cordys.crm.ai.dto.AiAuditSummaryResponse;
import cn.cordys.crm.ai.dto.FollowUpAnalysisResult;
import cn.cordys.crm.ai.dto.FollowUpAnalyzeRequest;
import cn.cordys.crm.ai.dto.KnowledgeUpsertRequest;
import cn.cordys.crm.ai.rag.KnowledgeDocument;
import cn.cordys.crm.ai.rag.RetrievedSnippet;
import cn.cordys.crm.ai.service.SalesCopilotService;
import cn.cordys.security.SessionUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.http.MediaType;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

@Tag(name = "AI 销售副驾驶")
@RestController
@RequestMapping("/ai/copilot")
public class AiSalesCopilotController {

    @Resource
    private SalesCopilotService salesCopilotService;

    @PostMapping("/analyze-follow-up")
    @Operation(summary = "分析跟进记录并结合 Hybrid RAG 给出风险评分与话术建议")
    public FollowUpAnalysisResult analyzeFollowUp(@Validated @RequestBody FollowUpAnalyzeRequest request) {
        return salesCopilotService.analyzeFollowUp(
                request,
                OrganizationContext.getOrganizationId(),
                SessionUtils.getUserId()
        );
    }

    @PostMapping(value = "/analyze-follow-up/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "基于虚拟线程的 SSE 流式跟进分析")
    public SseEmitter streamAnalyzeFollowUp(@Validated @RequestBody FollowUpAnalyzeRequest request) {
        return salesCopilotService.streamAnalyzeFollowUp(
                request,
                OrganizationContext.getOrganizationId(),
                SessionUtils.getUserId()
        );
    }

    @PostMapping("/knowledge")
    @Operation(summary = "写入或更新销售知识库文档")
    public KnowledgeDocument upsertKnowledge(@Validated @RequestBody KnowledgeUpsertRequest request) {
        return salesCopilotService.upsertKnowledge(request, OrganizationContext.getOrganizationId());
    }

    @GetMapping("/knowledge/search")
    @Operation(summary = "Hybrid RAG 混合检索销售知识库")
    public List<RetrievedSnippet> searchKnowledge(@RequestParam("query") String query,
                                                  @RequestParam(value = "topK", defaultValue = "3") int topK) {
        return salesCopilotService.searchKnowledge(OrganizationContext.getOrganizationId(), query, topK);
    }

    @GetMapping("/audit/summary")
    @Operation(summary = "查询组织 AI 调用审计与熔断器状态摘要")
    public AiAuditSummaryResponse getAuditSummary(@RequestParam(value = "days", defaultValue = "7") int days) {
        return salesCopilotService.getAuditSummary(OrganizationContext.getOrganizationId(), days);
    }
}
