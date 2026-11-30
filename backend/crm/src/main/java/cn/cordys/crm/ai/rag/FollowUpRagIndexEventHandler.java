package cn.cordys.crm.ai.rag;

import cn.cordys.common.event.CrmDomainEventHandler;
import cn.cordys.common.event.CrmEventType;
import cn.cordys.common.event.OutboxEvent;
import cn.cordys.common.util.JSON;
import cn.cordys.crm.follow.domain.FollowUpRecord;
import cn.cordys.mybatis.BaseMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Indexes newly created follow-up records delivered via the Outbox + Redis Streams event bus
 * into the Hybrid RAG knowledge base.
 */
@Slf4j
@Component
public class FollowUpRagIndexEventHandler implements CrmDomainEventHandler {

    private final KnowledgeDocRepository knowledgeDocRepository;
    private final TextEmbeddingVectorizer vectorizer;
    private final BaseMapper<FollowUpRecord> followUpRecordMapper;

    public FollowUpRagIndexEventHandler(KnowledgeDocRepository knowledgeDocRepository,
                                        TextEmbeddingVectorizer vectorizer,
                                        ObjectProvider<BaseMapper<FollowUpRecord>> followUpRecordMapperProvider) {
        this.knowledgeDocRepository = knowledgeDocRepository;
        this.vectorizer = vectorizer;
        this.followUpRecordMapper = followUpRecordMapperProvider.getIfAvailable();
    }

    @Override
    public String supportedEventType() {
        return CrmEventType.FOLLOW_UP_RECORD_CREATED;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void handle(OutboxEvent event) {
        if (event == null || StringUtils.isBlank(event.getAggregateId())) {
            return;
        }
        Map<String, Object> payload = StringUtils.isBlank(event.getPayload())
                ? Map.of()
                : JSON.parseMap(event.getPayload());

        String recordId = payload.get("recordId") != null
                ? String.valueOf(payload.get("recordId"))
                : event.getAggregateId();
        String content = payload.get("content") != null ? String.valueOf(payload.get("content")) : null;
        String customerId = payload.get("customerId") != null ? String.valueOf(payload.get("customerId")) : "";

        if (StringUtils.isBlank(content) && followUpRecordMapper != null) {
            FollowUpRecord record = followUpRecordMapper.selectByPrimaryKey(recordId);
            if (record != null) {
                content = record.getContent();
                if (StringUtils.isBlank(customerId)) {
                    customerId = StringUtils.defaultString(record.getCustomerId());
                }
            }
        }

        if (StringUtils.isBlank(content)) {
            log.debug("Skipped RAG indexing for follow-up record {} with blank content", recordId);
            return;
        }

        String title = StringUtils.isNotBlank(customerId)
                ? "跟进记录[" + customerId + "]"
                : "跟进记录[" + recordId + "]";
        long now = System.currentTimeMillis();
        float[] embedding = vectorizer.embed(title + " " + content);

        KnowledgeDocument doc = KnowledgeDocument.builder()
                .id("followup:" + recordId)
                .organizationId(StringUtils.defaultIfBlank(event.getOrganizationId(), "default"))
                .sourceType("FOLLOW_UP")
                .sourceId(recordId)
                .title(title)
                .content(content)
                .keywords("跟进记录")
                .embeddingJson(vectorizer.toJson(embedding))
                .createTime(now)
                .updateTime(now)
                .build();
        knowledgeDocRepository.upsert(doc);
    }
}
