-- 006_session_log.sql：会话日志存进数据库。
-- 会话日志原来是一个文件，由执行器写在它自己所在的机器上。接入层有多个副本、执行器有多台时，
-- 它们各自读不到别的机器上的文件（接入层要靠它展示对话记录，执行器要靠它从中断处接着运行）。
-- 存进数据库之后，任何一台机器都能读写同一个会话。
--
-- 一个会话同时只有一个执行器在写（会话里一次只跑一个任务），所以序号由执行器依次分配，
-- (session_id, seq) 上的主索引同时挡住两个执行器同时写同一个会话的情况。
-- 只插入、不修改、不删除：对话记录永久保留。

CREATE TABLE IF NOT EXISTS session_records (
  session_id CHAR(26) NOT NULL COMMENT '所属会话的标识',
  seq BIGINT UNSIGNED NOT NULL COMMENT '记录在会话里的序号，从 1 开始递增',
  at DATETIME(6) NOT NULL COMMENT '记录产生的时间',
  kind VARCHAR(32) NOT NULL COMMENT '记录的种类',
  payload MEDIUMBLOB NOT NULL COMMENT '记录的内容，JSON 文本，原样保存',
  PRIMARY KEY (session_id, seq)
) ENGINE = InnoDB COMMENT = '会话日志：一个会话里的全部记录';
