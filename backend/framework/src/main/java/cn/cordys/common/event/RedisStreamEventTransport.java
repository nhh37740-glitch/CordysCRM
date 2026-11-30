package cn.cordys.common.event;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.connection.RedisCallback;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Redis Streams transport backed by {@link StringRedisTemplate}.
 */
@Slf4j
@Component
public class RedisStreamEventTransport implements EventStreamTransport {

    private final StringRedisTemplate stringRedisTemplate;

    public RedisStreamEventTransport(ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        this.stringRedisTemplate = redisTemplateProvider.getIfAvailable();
    }

    @Override
    public String publish(String streamKey, OutboxEvent event) {
        if (stringRedisTemplate == null) {
            return "noop-" + event.getId();
        }
        Map<String, String> fields = toFieldMap(event);
        RecordId recordId = stringRedisTemplate.opsForStream()
                .add(StreamRecords.string(fields).withStreamKey(streamKey));
        return recordId == null ? null : recordId.getValue();
    }

    @Override
    public void ensureConsumerGroup(String streamKey, String groupName) {
        if (stringRedisTemplate == null) {
            return;
        }
        try {
            stringRedisTemplate.execute((RedisCallback<Void>) connection -> {
                connection.streamCommands().xGroupCreate(
                        streamKey.getBytes(StandardCharsets.UTF_8),
                        groupName,
                        ReadOffset.latest(),
                        true
                );
                return null;
            });
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
                return;
            }
            Throwable cause = e.getCause();
            if (cause != null && cause.getMessage() != null && cause.getMessage().contains("BUSYGROUP")) {
                return;
            }
            log.debug("Ensure Redis stream consumer group {} on {}: {}", groupName, streamKey, e.getMessage());
        }
    }

    @Override
    public List<StreamRecordMessage> readGroup(String streamKey, String groupName, String consumerName, int count) {
        if (stringRedisTemplate == null) {
            return List.of();
        }
        List<MapRecord<String, Object, Object>> records = stringRedisTemplate.opsForStream().read(
                Consumer.from(groupName, consumerName),
                StreamReadOptions.empty().count(Math.max(1, count)),
                StreamOffset.create(streamKey, ReadOffset.lastConsumed())
        );
        if (records == null || records.isEmpty()) {
            return List.of();
        }
        List<StreamRecordMessage> result = new ArrayList<>(records.size());
        for (MapRecord<String, Object, Object> record : records) {
            result.add(new StreamRecordMessage(record.getId().getValue(), fromFieldMap(record.getValue())));
        }
        return result;
    }

    @Override
    public void acknowledge(String streamKey, String groupName, String messageId) {
        if (stringRedisTemplate == null || messageId == null) {
            return;
        }
        stringRedisTemplate.opsForStream().acknowledge(streamKey, groupName, messageId);
    }

    @Override
    public String publishToDlq(String dlqStreamKey, OutboxEvent event, String errorReason) {
        if (stringRedisTemplate == null) {
            return "noop-dlq-" + event.getId();
        }
        Map<String, String> fields = toFieldMap(event);
        fields.put("errorReason", errorReason == null ? "" : errorReason);
        fields.put("deadAt", String.valueOf(System.currentTimeMillis()));
        RecordId recordId = stringRedisTemplate.opsForStream()
                .add(StreamRecords.string(fields).withStreamKey(dlqStreamKey));
        return recordId == null ? null : recordId.getValue();
    }

    private static Map<String, String> toFieldMap(OutboxEvent event) {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("id", safe(event.getId()));
        map.put("eventType", safe(event.getEventType()));
        map.put("aggregateType", safe(event.getAggregateType()));
        map.put("aggregateId", safe(event.getAggregateId()));
        map.put("organizationId", safe(event.getOrganizationId()));
        map.put("payload", safe(event.getPayload()));
        map.put("retryCount", String.valueOf(event.getRetryCount()));
        map.put("maxRetries", String.valueOf(event.getMaxRetries()));
        map.put("createTime", String.valueOf(event.getCreateTime()));
        return map;
    }

    private static OutboxEvent fromFieldMap(Map<Object, Object> values) {
        return OutboxEvent.builder()
                .id(str(values.get("id")))
                .eventType(str(values.get("eventType")))
                .aggregateType(str(values.get("aggregateType")))
                .aggregateId(str(values.get("aggregateId")))
                .organizationId(str(values.get("organizationId")))
                .payload(str(values.get("payload")))
                .retryCount(parseInt(values.get("retryCount"), 0))
                .maxRetries(parseInt(values.get("maxRetries"), 3))
                .createTime(parseLong(values.get("createTime"), 0L))
                .build();
    }

    private static String safe(String v) {
        return v == null ? "" : v;
    }

    private static String str(Object v) {
        return v == null ? null : String.valueOf(v);
    }

    private static int parseInt(Object v, int fallback) {
        try {
            return v == null ? fallback : Integer.parseInt(String.valueOf(v));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private static long parseLong(Object v, long fallback) {
        try {
            return v == null ? fallback : Long.parseLong(String.valueOf(v));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
