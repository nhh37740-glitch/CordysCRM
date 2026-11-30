CREATE TABLE IF NOT EXISTS crm_outbox_event (
    id                VARCHAR(64)  NOT NULL COMMENT '事件唯一ID',
    event_type        VARCHAR(64)  NOT NULL COMMENT '领域事件类型',
    aggregate_type    VARCHAR(64)  NOT NULL COMMENT '聚合根类型',
    aggregate_id      VARCHAR(64)  NOT NULL COMMENT '聚合根ID',
    organization_id   VARCHAR(64)  NOT NULL COMMENT '组织ID',
    payload           TEXT         NOT NULL COMMENT 'JSON 事件载荷',
    status            VARCHAR(20)  NOT NULL COMMENT 'PENDING/PUBLISHED/CONSUMED/DEAD',
    retry_count       INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
    max_retries       INT          NOT NULL DEFAULT 3 COMMENT '最大重试次数',
    next_retry_time   BIGINT       NOT NULL DEFAULT 0 COMMENT '下次重试时间戳(ms)',
    stream_message_id VARCHAR(64)  NULL     COMMENT 'Redis Stream 消息ID',
    last_error        VARCHAR(500) NULL     COMMENT '最近一次错误信息',
    create_time       BIGINT       NOT NULL COMMENT '创建时间(ms)',
    update_time       BIGINT       NOT NULL COMMENT '更新时间(ms)',
    PRIMARY KEY (id),
    INDEX idx_outbox_status_retry (status, next_retry_time),
    INDEX idx_outbox_aggregate (aggregate_type, aggregate_id)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_general_ci
  COMMENT = 'Transactional Outbox 本地消息表';
