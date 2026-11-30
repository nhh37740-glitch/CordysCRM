package cn.cordys.common.event;

/**
 * Envelope pairing a transport stream message identifier with its deserialized {@link OutboxEvent}.
 */
public record StreamRecordMessage(String messageId, OutboxEvent event) {
}
