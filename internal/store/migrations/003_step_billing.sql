-- 003_step_billing.sql：计费改为按步扣减，去掉整任务的预扣和结算。
--
-- 额度不再在提交时预扣。每次模型请求结束后按实际用量扣减，最多扣到额度上限，
-- 所以账户里只有"已用"一栏，任务表里也不再需要预扣额和结算标记。

ALTER TABLE tasks
  DROP COLUMN reserved_credits,
  DROP COLUMN settled;

ALTER TABLE tenant_accounts
  DROP COLUMN reserved,
  COMMENT = '租户额度账户：可用额度 = 额度上限 - 已用；已用最多涨到额度上限，不会出现负的可用额度';
