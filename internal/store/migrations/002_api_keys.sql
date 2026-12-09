-- 002_api_keys.sql：接入层的调用凭据。
-- 调用方用密钥证明身份，网关按密钥找到租户。表里只存密钥的哈希值，不存密钥本身：
-- 数据库泄露时，拿到的哈希值不能用来调用接口。

CREATE TABLE IF NOT EXISTS api_keys (
  id           CHAR(26)     NOT NULL,
  tenant_id    CHAR(26)     NOT NULL,
  name         VARCHAR(128) NOT NULL DEFAULT '' COMMENT '备注名，方便区分多个密钥',
  key_hash     CHAR(64)     NOT NULL COMMENT '密钥的 SHA-256 哈希（十六进制）',
  prefix       VARCHAR(16)  NOT NULL COMMENT '密钥开头几位，展示用，不能用来调用',
  revoked       TINYINT(1)   NOT NULL DEFAULT 0,
  created_at   DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  last_used_at DATETIME(3)   NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_api_keys_hash (key_hash),
  KEY idx_api_keys_tenant (tenant_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT '接入层调用凭据';
