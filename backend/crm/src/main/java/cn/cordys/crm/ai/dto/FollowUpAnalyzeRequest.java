package cn.cordys.crm.ai.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request payload for analyzing a follow-up note with Hybrid RAG + LLM.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class FollowUpAnalyzeRequest {

    @Schema(description = "可选，关联跟进记录ID")
    private String followUpRecordId;

    @Schema(description = "跟进记录正文（未传记录ID时必填）")
    private String content;

    @Schema(description = "RAG 召回条数，默认 3")
    private Integer topK = 3;
}
