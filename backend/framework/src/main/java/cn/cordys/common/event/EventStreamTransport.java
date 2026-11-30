package cn.cordys.common.event;

import java.util.List;

/**
 * Stream messaging transport abstraction (Redis Streams in production, in-memory in unit tests).
 */
public interface EventStreamTransport {

    String publish(String streamKey, OutboxEvent event);

    void ensureConsumerGroup(String streamKey, String groupName);

    List<StreamRecordMessage> readGroup(String streamKey, String groupName, String consumerName, int count);

    void acknowledge(String streamKey, String groupName, String messageId);

    String publishToDlq(String dlqStreamKey, OutboxEvent event, String errorReason);
}
