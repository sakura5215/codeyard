-- 009_rsi.sql：RSI 递归自我改进（记忆+技能层）。
-- 任务成功后由独立反思调用把解法提炼成技能（candidate），经晋升门成为 active 后，
-- 相似任务经全文检索注入复用（渐进披露：索引进系统提示词，正文按需读）。

-- 任务级开关：成功结束后是否提炼技能。默认开；提交任务时可以显式关掉。
ALTER TABLE tasks ADD COLUMN rsi TINYINT(1) NOT NULL DEFAULT 1 COMMENT '成功结束后是否提炼技能';

-- 技能本体。状态机 candidate → active → archived / rejected；租户内名字唯一。
-- provenance_task_id 记录来源任务，任何时候可追溯回滚。
CREATE TABLE skills (
  id CHAR(26) NOT NULL,
  tenant_id CHAR(26) NOT NULL,
  name VARCHAR(64) NOT NULL,
  description VARCHAR(128) NOT NULL,
  body MEDIUMTEXT NOT NULL,
  tags VARCHAR(255) NOT NULL DEFAULT '',
  status VARCHAR(16) NOT NULL DEFAULT 'candidate',
  provenance_task_id CHAR(26) NOT NULL DEFAULT '',
  use_count INT NOT NULL DEFAULT 0,
  last_used_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uq_skills_tenant_name (tenant_id, name),
  KEY idx_skills_tenant_status (tenant_id, status),
  FULLTEXT KEY ft_skills (name, description, tags, body) WITH PARSER ngram
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='RSI 技能库（记忆+技能层）';

-- 技能使用留痕：哪次任务用了哪个技能。晋升门与后续评测裁决的归因依据。
CREATE TABLE skill_usage (
  id BIGINT NOT NULL AUTO_INCREMENT,
  skill_id CHAR(26) NOT NULL,
  task_id CHAR(26) NOT NULL,
  used_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  KEY idx_skill_usage_skill (skill_id),
  KEY idx_skill_usage_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='技能使用记录';
