package cn.cordys.crm.ai.rag;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Knowledge base document persisted in {@code crm_ai_knowledge_doc}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KnowledgeDocument {
    private String id;
    private String organizationId;
    private String sourceType;
    private String sourceId;
    private String title;
    private String content;
    private String keywords;
    private String embeddingJson;
    private long createTime;
    private long updateTime;
}
