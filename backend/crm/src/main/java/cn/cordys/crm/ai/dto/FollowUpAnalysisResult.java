package cn.cordys.crm.ai.dto;

import cn.cordys.crm.ai.rag.RetrievedSnippet;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * Structured sales intelligence extracted from a follow-up note.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FollowUpAnalysisResult {
    private List<String> customerPainPoints;
    private String budgetSignal;
    private String decisionMaker;
    private String churnRiskLevel;
    private int churnRiskScore;
    private List<String> nextBestActions;
    private String recommendedScript;
    private List<RetrievedSnippet> references;
    private String modelRequested;
    private String modelUsed;
    private boolean fallbackTriggered;
    private boolean degraded;
    private int totalTokens;
    private long latencyMs;
}
