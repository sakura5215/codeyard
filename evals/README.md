# 评测任务集

评测与指标模块的任务集（设计见《CodeYard_架构设计.md》2.11 节）。每个任务一个目录：

- `task.json`：给模型的任务指令、分类、运行上限。`empty_workspace: true` 表示任务在空仓库里做。
- `repo/`：夹具仓库的文件（普通文件，跑批时由 bench 临时 init 成 git 仓库再克隆给沙箱）。
- `verify/`：断言文件。任务结束后由 bench 拷进工作区执行 `verify.sh`，退出码 0 即通过；
  模型在任务运行期间看不到这里的内容。补测试类任务的 `sabotage/` 里放破坏版实现，用来验证模型写的测试真的有效（换上破坏版必须失败）。

分类：`smoke` 冒烟（与 fake-coder 脚本吻合，用于自测评测链路本身）、`write` 新写模块、`fix` 修 bug、
`refactor` 重构、`test` 补测试、`cross` 跨文件改动。

跑批：`bash scripts/bench-direct.sh`（直调 harness，起 fakellm 后跑）；接真实模型改 LLM_BASE_URL。
结果在 `evals/results/`（不入库），对比两份报告：`go run ./cmd/bench compare a.json b.json`。
