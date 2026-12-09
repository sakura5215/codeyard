# CodeYard（代码码头）

异步编码任务平台：通过 API 提交编码任务，任务进入 Kafka 排队，由云端 worker 池执行，执行过程以事件流推送进度，结果交付 diff/PR，用量异步入账。

- 技术栈：Go、Gin、gRPC、Kafka、MySQL、Redis、Docker、Kubernetes；推理对接 vLLM。
- 架构设计文档：`CodeYard_架构设计.md`。

## 目录

```
cmd/        进程入口：gateway（接入层）、worker（执行）、billing（计费）、fakellm（假的推理服务）、flowdump（打印消息流）
internal/   全部实现代码，按职责分包
deploy/     本地依赖的 docker compose
scripts/    端到端演示脚本
```

## 开发

```
make dev-up             启动本地依赖：Kafka（9092）和 MySQL（3307）
make test               单元测试
make test-integration  连接真实的 Kafka 和 MySQL 跑集成测试
make test-docker       连接真实的 Docker 测试任务容器（先 docker build -t codeyard-sandbox deploy/sandbox）
make test-linux        在 Linux 容器里跑单元测试：开发在 Windows 上，平台运行在 Linux 上
make e2e                端到端演示：提交一个任务，看它在三个主题之间的消息流
make build              编译
make lint               静态检查
```

## 任务在容器里执行

模型的命令不直接在本机运行，而是在任务容器里执行。执行器默认使用 Docker，镜像由 `deploy/sandbox/Dockerfile` 构建：

```
docker build -t codeyard-sandbox deploy/sandbox
```

每个会话有一个容器，工作区目录挂载在容器的 `/workspace`：

- 容器没有网络、没有任何特权、不能提升权限，同时存在的进程数有上限。
- 命令到达时限后被结束，它带起来的后台进程也一起结束。
- 文件工具只读写当前工作区里的文件，不顺着符号链接读写到工作区之外。
- 任务结束后容器停掉、文件保留；同一会话的下一个任务在原来的目录上重新启动容器，接着上一次的文件继续做。

开发时想在本机目录里直接执行命令，设置 `SANDBOX=local`。它不做隔离，不能用来运行不可信的代码。

任务镜像里只需要有 `sh`、`timeout`（coreutils）和 `/proc`，可以换成别的镜像：通过 `SANDBOX_IMAGE` 指定默认镜像，或者在提交任务时为这个任务指定镜像。

## 接口

调用方在 `Authorization` 头里带上 `Bearer <密钥>`。密钥和租户通过管理接口开通（请求头 `X-Admin-Token`）。

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/admin/tenants` | 开通租户，同时发放第一把密钥 |
| POST | `/v1/admin/tenants/:id/keys` | 再发一把密钥 |
| POST | `/v1/admin/prices` | 设置模型单价（每百万 token 的积分） |
| POST | `/v1/tasks` | 提交任务（一次请求是一个批次，可以包含多个任务） |
| GET | `/v1/tasks/:id` | 查询任务 |
| GET | `/v1/tasks` | 列出任务 |
| POST | `/v1/tasks/:id/cancel` | 取消任务 |
| GET | `/v1/tasks/:id/events?after=N` | 进度事件（服务器推送，`after` 是已收到的序号） |
| GET | `/v1/tasks/:id/usage` | 用量明细 |
| POST | `/v1/tasks/:id/continue` | 在会话里发一句话：会话空闲时成为新任务的指令，会话忙时排队（见"会话"） |
| GET | `/v1/sessions/:id` | 会话：里面的全部任务（含各自怎么结束的）、到此刻为止的对话记录、还在排队的用户消息 |
| GET | `/v1/account` | 额度账户 |
| GET | `/v1/batches`、`/v1/batches/:id` | 批次及其进度 |

## 会话

一个会话对应一份对话记录和一个工作区。提交任务时开一个新会话；任务结束之后（做完了，或者因为额度用尽、超时、被取消等原因停下），
用户可以接着上一次的结果继续提要求：

```
POST /v1/tasks/<会话里任意一个任务>/continue
{"instruction": "继续上一个回答的后续吧"}
```

- 新任务和原来的任务属于同一个会话：模型看到之前的完整对话，上一次写的文件还在工作区里，不会从头再来。
- 只有用户主动发消息时才起新任务。额度恢复之后，停下的任务不会被自动重新执行。
- 可用额度为零时返回 402。
- worker 失联导致的任务中断由平台自动处理：任务被放回队列，从断点继续，不重做已完成的部分。
- 任务结束后工作区保留 `WORKSPACE_TTL` 秒（默认 86400），之后清理；对话记录一直保留。

用户不必等任务结束再发消息。同一个接口按会话此刻的状态决定这句话的去向：

| 会话状态 | 返回 | 这句话的去向 |
|---|---|---|
| 空闲（没有任务在排队或运行） | 201 | 成为新任务的指令，马上开始运行 |
| 忙（有任务在排队或运行） | 202 | 排队；正在运行的任务在下一轮请求模型之前把它加进对话，进度里有一条 `user_message_delivered` 事件 |
| 重复请求（同一个幂等键） | 200 | 返回第一次请求的结果 |

- 排队的消息最多 32 条，超过返回 409（`inbox_full`）。会话忙时这句话不能为空，否则返回 409（`session_busy`）。
- 消息到了而任务先结束：最早的那条排队的消息自动成为一个新任务，接着上一次的结果继续做。
- 任务不会被新消息打断：正在进行的这一轮照常做完，模型在下一次请求时看到新消息。
- 还没交给模型的消息在 `GET /v1/sessions/:id` 的 `pending_messages` 里。

任务怎么结束，分四种，各有一种进度事件，每个任务结束时进度里一定有其中一条：

| 事件 | 含义 |
|---|---|
| `run_finished` | 正常结束，模型给出了最终回答 |
| `run_stopped` | 中途停下，不是出错：`reason_code` 是 `quota_exhausted`（额度不够）、`max_turns`（轮数达到上限）或 `timeout`（运行时间达到上限） |
| `run_failed` | 出错结束，`error` 写明原因 |
| `run_cancelled` | 被用户取消 |

查询任务时，`outcome` 字段用同样的分类（`kind`：`completed`、`stopped`、`failed`、`cancelled`）说明它怎么结束的，并带 `can_continue`。

## 额度

- 每次模型请求之前，worker 预估这次请求的花费并和可用额度比较；不够就不发请求，任务以 `quota_exhausted` 结束。
- 请求之后按实际用量和单价扣减，最多扣到额度上限，可用额度不会是负数。每次扣减有一条 `credits_charged` 进度事件。
- 提交任务时不扣额度；可用额度为零时提交返回 402。
- 用量明细由计费进程异步入账，稍晚于扣减到达。
