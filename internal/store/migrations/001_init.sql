-- 001_init.sql：CodeYard 的全部数据表。
-- 事实类数据（账本、事件）只追加不修改；状态类数据（任务）以任务表为唯一真相源。

CREATE TABLE IF NOT EXISTS tenants (
  id           CHAR(26)     NOT NULL,
  name         VARCHAR(128) NOT NULL,
  quota_limit  BIGINT       NOT NULL DEFAULT 0 COMMENT '额度上限，单位是积分',
  created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uk_tenants_name (name)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '租户';

CREATE TABLE IF NOT EXISTS tenant_accounts (
  tenant_id   CHAR(26)    NOT NULL,
  reserved    BIGINT      NOT NULL DEFAULT 0 COMMENT '已为进行中任务预扣的积分',
  used        BIGINT      NOT NULL DEFAULT 0 COMMENT '已经消费掉的积分',
  updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (tenant_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '租户额度账户：可用额度 = 额度上限 - 预扣 - 已用';

CREATE TABLE IF NOT EXISTS model_prices (
  model                 VARCHAR(128) NOT NULL,
  prompt_per_million    BIGINT NOT NULL DEFAULT 0 COMMENT '每百万输入 token 的积分（未命中缓存部分）',
  cached_per_million    BIGINT NOT NULL DEFAULT 0 COMMENT '每百万命中缓存的输入 token 的积分',
  completion_per_million BIGINT NOT NULL DEFAULT 0 COMMENT '每百万输出 token 的积分',
  updated_at            DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (model)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '模型单价';

CREATE TABLE IF NOT EXISTS batches (
  id                  CHAR(26)     NOT NULL,
  tenant_id           CHAR(26)     NOT NULL,
  instruction         TEXT         NOT NULL COMMENT '整个批次共用的任务指令',
  model               VARCHAR(128) NOT NULL,
  sandbox_image       VARCHAR(255) NOT NULL DEFAULT '' COMMENT '为空表示使用默认镜像',
  max_runtime_seconds INT          NOT NULL,
  created_at          DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  KEY idx_batches_tenant_created (tenant_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '任务批次：只存配置和时间，状态按任务表统计';

CREATE TABLE IF NOT EXISTS tasks (
  id                 CHAR(26)      NOT NULL,
  tenant_id          CHAR(26)      NOT NULL,
  batch_id           CHAR(26)      NOT NULL,
  idempotency_key    VARCHAR(128)  NULL COMMENT '提交方给的幂等键，与租户 ID 联合唯一；为空表示不参与幂等',
  repo_url           VARCHAR(512)  NOT NULL,
  base_branch        VARCHAR(255)  NOT NULL DEFAULT '',
  instruction        TEXT          NOT NULL,
  status             VARCHAR(16)   NOT NULL COMMENT 'queued / running / succeeded / failed / cancelled',
  worker_id          VARCHAR(128)  NOT NULL DEFAULT '' COMMENT '正在执行它的 worker，用于排查"',
  cancel_requested   TINYINT(1)    NOT NULL DEFAULT 0 COMMENT '取消标记：worker 每轮检查一次',
  attempts           INT           NOT NULL DEFAULT 0 COMMENT '被 worker 领取的次数，含重试',
  max_runtime_seconds INT          NOT NULL,
  model              VARCHAR(128)  NOT NULL,
  result             JSON          NULL,
  last_error         TEXT          NULL,
  prompt_tokens     BIGINT        NOT NULL DEFAULT 0 COMMENT '任务结束时写入的用量汇总，明细在账本',
  completion_tokens BIGINT        NOT NULL DEFAULT 0,
  cached_tokens     BIGINT        NOT NULL DEFAULT 0,
  reasoning_tokens  BIGINT        NOT NULL DEFAULT 0,
  reserved_credits   BIGINT        NOT NULL DEFAULT 0 COMMENT '提交时为这个任务预扣的积分，结算时按这个数退回',
  settled            TINYINT(1)    NOT NULL DEFAULT 0 COMMENT '是否已经结算，防止重复结算',
  created_at         DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  started_at         DATETIME(3)   NULL,
  finished_at        DATETIME(3)   NULL,
  updated_at         DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uk_tasks_tenant_idem (tenant_id, idempotency_key),
  KEY idx_tasks_status_updated (status, updated_at),
  KEY idx_tasks_batch_status (batch_id, status),
  KEY idx_tasks_tenant_created (tenant_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '任务台账，任务状态的唯一真相源';

CREATE TABLE IF NOT EXISTS usage_ledger (
  id                BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  event_id          VARCHAR(96)    NOT NULL COMMENT '用量事件的唯一标识，用来挡住消息队列的重复投递',
  task_id           CHAR(26)        NOT NULL,
  tenant_id         CHAR(26)        NOT NULL,
  turn              INT             NOT NULL,
  kind               VARCHAR(16)    NOT NULL COMMENT 'model（模型请求） / compaction（生成摘要）',
  model             VARCHAR(128)    NOT NULL,
  prompt_tokens     BIGINT          NOT NULL DEFAULT 0,
  completion_tokens BIGINT          NOT NULL DEFAULT 0,
  cached_tokens     BIGINT          NOT NULL DEFAULT 0,
  reasoning_tokens  BIGINT          NOT NULL DEFAULT 0,
  credits           BIGINT          NOT NULL DEFAULT 0 COMMENT '按写入时的单价折算的积分',
  occurred_at       DATETIME(3)     NOT NULL COMMENT '用量实际发生的时间',
  created_at        DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uk_ledger_event (event_id),
  KEY idx_ledger_task (task_id, id),
  KEY idx_ledger_tenant_created (tenant_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '用量明细账本，只追加不修改';

CREATE TABLE IF NOT EXISTS task_events (
  task_id  CHAR(26)     NOT NULL,
  seq      INT          NOT NULL COMMENT '任务内的事件序号，从 1 开始',
  type     VARCHAR(32)  NOT NULL,
  payload  JSON         NOT NULL,
  at       DATETIME(3)  NOT NULL,
  PRIMARY KEY (task_id, seq),
  KEY idx_task_events_at (at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '进度事件的短期缓存，断线重连后按序号补发';
