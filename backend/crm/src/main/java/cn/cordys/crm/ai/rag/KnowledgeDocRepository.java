package cn.cordys.crm.ai.rag;

import java.util.List;

/**
 * Persistence contract for {@code crm_ai_knowledge_doc}.
 */
public interface KnowledgeDocRepository {

    void upsert(KnowledgeDocument doc);

    List<KnowledgeDocument> findByOrganization(String organizationId, int limit);

    List<KnowledgeDocument> searchLexical(String organizationId, String query, int limit);
}
