package cn.cordys.crm.ai.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request payload for upserting a sales playbook or win/loss case into Hybrid RAG.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class KnowledgeUpsertRequest {

    private String id;

    private String sourceType = "PLAYBOOK";

    private String sourceId;

    @NotBlank(message = "title must not be blank")
    private String title;

    @NotBlank(message = "content must not be blank")
    private String content;

    private String keywords;
}
