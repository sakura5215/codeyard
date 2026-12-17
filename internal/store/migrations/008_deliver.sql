-- 008_deliver.sql：任务完成后的交付开关。
-- 打开的任务在成功结束后由平台推送交付分支并创建合并请求（代码改动交付闭环，计划书优先级 2）。
-- 默认开启：交付是平台的核心职能；提交任务时可以显式关掉。

ALTER TABLE tasks ADD COLUMN deliver TINYINT(1) NOT NULL DEFAULT 1 COMMENT '成功结束后是否交付：推送交付分支并创建合并请求';
