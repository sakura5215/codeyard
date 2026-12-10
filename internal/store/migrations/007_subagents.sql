-- 007_subagents.sql：子智能体。
-- 主智能体可以把一块工作派给子智能体，子智能体的记录和主智能体的记录写进同一份会话日志，
-- 靠这一列区分每条记录属于谁（为空是主智能体的记录）。已有记录全部是主智能体的，默认值为空串。
ALTER TABLE session_records
  ADD COLUMN agent VARCHAR(64) NOT NULL DEFAULT '' COMMENT '这条记录所属的子智能体的标识；主智能体的记录为空' AFTER kind;

-- 提交任务时可以关掉子智能体（默认开启）。它是批次的一项设置，和模型、沙箱镜像一样：
-- 同一个批次里的任务按同样的方式运行。
ALTER TABLE batches
  ADD COLUMN allow_subagents TINYINT(1) NOT NULL DEFAULT 1 COMMENT '是否允许模型派出子智能体：1 允许，0 不允许' AFTER max_runtime_seconds;

-- 账本里记下每一笔用量是主智能体还是哪个子智能体发出的。子智能体的轮数和主智能体各自从 1 数起，
-- 所以事件标识里也要带上子智能体的标识，两条用量才不会撞在一起（旧的标识不带它，保持不变）。
ALTER TABLE usage_ledger
  ADD COLUMN agent VARCHAR(64) NOT NULL DEFAULT '' COMMENT '发出这次请求的子智能体的标识；主智能体为空' AFTER kind;
