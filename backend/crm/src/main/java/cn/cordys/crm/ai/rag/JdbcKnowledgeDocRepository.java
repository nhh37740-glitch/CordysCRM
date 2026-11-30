package cn.cordys.crm.ai.rag;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * JDBC implementation of {@link KnowledgeDocRepository} supporting MySQL FULLTEXT and LIKE fallback.
 */
@Repository
public class JdbcKnowledgeDocRepository implements KnowledgeDocRepository {

    private static final RowMapper<KnowledgeDocument> ROW_MAPPER = (rs, rowNum) -> KnowledgeDocument.builder()
            .id(rs.getString("id"))
            .organizationId(rs.getString("organization_id"))
            .sourceType(rs.getString("source_type"))
            .sourceId(rs.getString("source_id"))
            .title(rs.getString("title"))
            .content(rs.getString("content"))
            .keywords(rs.getString("keywords"))
            .embeddingJson(rs.getString("embedding_json"))
            .createTime(rs.getLong("create_time"))
            .updateTime(rs.getLong("update_time"))
            .build();

    private final JdbcTemplate jdbcTemplate;

    public JdbcKnowledgeDocRepository(ObjectProvider<JdbcTemplate> jdbcTemplateProvider) {
        this.jdbcTemplate = jdbcTemplateProvider.getIfAvailable();
    }

    @Override
    public void upsert(KnowledgeDocument doc) {
        if (jdbcTemplate == null) {
            return;
        }
        jdbcTemplate.update(
                """
                INSERT INTO crm_ai_knowledge_doc (
                    id, organization_id, source_type, source_id, title,
                    content, keywords, embedding_json, create_time, update_time
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE
                    title = VALUES(title),
                    content = VALUES(content),
                    keywords = VALUES(keywords),
                    embedding_json = VALUES(embedding_json),
                    update_time = VALUES(update_time)
                """,
                doc.getId(),
                doc.getOrganizationId(),
                doc.getSourceType(),
                doc.getSourceId(),
                doc.getTitle(),
                doc.getContent(),
                doc.getKeywords(),
                doc.getEmbeddingJson(),
                doc.getCreateTime(),
                doc.getUpdateTime()
        );
    }

    @Override
    public List<KnowledgeDocument> findByOrganization(String organizationId, int limit) {
        if (jdbcTemplate == null) {
            return List.of();
        }
        return jdbcTemplate.query(
                """
                SELECT * FROM crm_ai_knowledge_doc
                WHERE organization_id = ?
                ORDER BY update_time DESC
                LIMIT ?
                """,
                ROW_MAPPER,
                organizationId,
                Math.max(1, limit)
        );
    }

    @Override
    public List<KnowledgeDocument> searchLexical(String organizationId, String query, int limit) {
        if (jdbcTemplate == null || StringUtils.isBlank(query)) {
            return List.of();
        }
        String trimmed = query.trim();
        if (trimmed.length() >= 3) {
            try {
                List<KnowledgeDocument> fulltext = jdbcTemplate.query(
                        """
                        SELECT * FROM crm_ai_knowledge_doc
                        WHERE organization_id = ?
                          AND MATCH(title, content) AGAINST(? IN NATURAL LANGUAGE MODE)
                        LIMIT ?
                        """,
                        ROW_MAPPER,
                        organizationId,
                        trimmed,
                        Math.max(1, limit)
                );
                if (!fulltext.isEmpty()) {
                    return fulltext;
                }
            } catch (Exception ignored) {
                // Fall back to LIKE below if fulltext parser yields no results
            }
        }
        String like = "%" + StringUtils.abbreviate(trimmed, 60) + "%";
        return jdbcTemplate.query(
                """
                SELECT * FROM crm_ai_knowledge_doc
                WHERE organization_id = ?
                  AND (title LIKE ? OR content LIKE ? OR keywords LIKE ?)
                ORDER BY update_time DESC
                LIMIT ?
                """,
                ROW_MAPPER,
                organizationId,
                like,
                like,
                like,
                Math.max(1, limit)
        );
    }
}
