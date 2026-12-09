-- 004_sessions.sql：任务归属会话。
-- 一个会话对应一份对话记录和一个工作区；会话里的第一个任务之后，用户可以接着上一次的结果继续提要求，
-- 每次继续是一个新的任务。会话的标识就是它第一个任务的标识。

ALTER TABLE tasks ADD COLUMN session_id CHAR(26) NOT NULL DEFAULT '' COMMENT '所属会话的标识，即会话里第一个任务的标识；自己就是第一个任务时等于 id';
UPDATE tasks SET session_id = id WHERE session_id = '';
ALTER TABLE tasks ADD KEY idx_tasks_session (session_id, id);
