-- 005_session_messages.sql：会话的消息队列。
-- 用户在任务还在进行时发来的消息先放在这里，不丢失：正在运行的任务在下一轮请求模型之前把它加进对话；
-- 如果任务先结束了，最早的那条消息成为一个新任务的指令。会话空闲时发来的消息不经过这张表，直接成为新任务。

CREATE TABLE IF NOT EXISTS session_messages (
  id                 CHAR(26)     NOT NULL,
  session_id         CHAR(26)     NOT NULL COMMENT '所属会话的标识，即会话里第一个任务的标识',
  tenant_id          CHAR(26)     NOT NULL,
  content            TEXT         NOT NULL COMMENT '用户发来的这句话',
  status             VARCHAR(16)  NOT NULL COMMENT 'pending（还没交给模型） / delivered（已经交给模型）',
  idempotency_key    VARCHAR(128) NULL COMMENT '调用方给的幂等键，与租户 ID 联合唯一；为空表示不参与幂等',
  delivered_task_id  CHAR(26)     NOT NULL DEFAULT '' COMMENT '这条消息交给了哪个任务：中途加进对话时是当时正在运行的任务，任务结束后成为新任务的指令时是那个新任务',
  created_at         DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  delivered_at       DATETIME(3)  NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_session_messages_tenant_idem (tenant_id, idempotency_key),
  KEY idx_session_messages_session_status (session_id, status, id),
  KEY idx_session_messages_status_session (status, session_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '会话的消息队列：用户在任务进行期间发来的消息';
