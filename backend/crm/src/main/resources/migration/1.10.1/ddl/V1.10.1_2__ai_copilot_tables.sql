CREATE TABLE IF NOT EXISTS crm_ai_knowledge_doc (
    id              VARCHAR(64)  NOT NULL COMMENT '知识文档ID',
    organization_id VARCHAR(64)  NOT NULL COMMENT '组织ID',
    source_type     VARCHAR(32)  NOT NULL COMMENT '来源类型(FOLLOW_UP/PLAYBOOK/WIN_CASE)',
    source_id       VARCHAR(64)  NULL     COMMENT '来源业务记录ID',
    title           VARCHAR(255) NOT NULL COMMENT '文档标题',
    content         TEXT         NOT NULL COMMENT '文档正文',
    keywords        VARCHAR(500) NULL     COMMENT '关键词标签',
    embedding_json  TEXT         NOT NULL COMMENT '轻量稠密向量JSON',
    create_time     BIGINT       NOT NULL COMMENT '创建时间(ms)',
    update_time     BIGINT       NOT NULL COMMENT '更新时间(ms)',
    PRIMARY KEY (id),
    INDEX idx_ai_kb_org_source (organization_id, source_type, source_id),
    FULLTEXT INDEX ft_ai_kb_title_content (title, content)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_general_ci
  COMMENT = 'AI 销售副驾驶混合检索知识库表';

CREATE TABLE IF NOT EXISTS crm_ai_audit_log (
    id                 VARCHAR(64)  NOT NULL COMMENT '审计日志ID',
    organization_id    VARCHAR(64)  NOT NULL COMMENT '组织ID',
    user_id            VARCHAR(64)  NOT NULL COMMENT '用户ID',
    scenario           VARCHAR(64)  NOT NULL COMMENT '调用场景',
    model_requested    VARCHAR(128) NOT NULL COMMENT '主选模型',
    model_used         VARCHAR(128) NOT NULL COMMENT '实际使用模型',
    fallback_triggered TINYINT(1)   NOT NULL DEFAULT 0 COMMENT '是否触发降级',
    prompt_tokens      INT          NOT NULL DEFAULT 0 COMMENT '输入Token数',
    completion_tokens  INT          NOT NULL DEFAULT 0 COMMENT '输出Token数',
    total_tokens       INT          NOT NULL DEFAULT 0 COMMENT '总Token数',
    latency_ms         BIGINT       NOT NULL DEFAULT 0 COMMENT '耗时(ms)',
    status             VARCHAR(32)  NOT NULL COMMENT '状态(SUCCESS/DEGRADED/FAILED)',
    error_message      VARCHAR(500) NULL     COMMENT '错误信息',
    create_time        BIGINT       NOT NULL COMMENT '创建时间(ms)',
    PRIMARY KEY (id),
    INDEX idx_ai_audit_org_time (organization_id, create_time)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_general_ci
  COMMENT = 'AI 调用审计与Token配额统计表';
