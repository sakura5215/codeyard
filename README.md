# CodeYard（代码码头）

异步编码任务平台：通过 API 提交编码任务，任务进入 Kafka 排队，由云端 worker 池执行，执行过程以事件流推送进度，结果交付 diff/PR，用量异步入账。

- 技术栈：Go、Gin、gRPC、Kafka、MySQL、Redis、Docker、Kubernetes；推理对接 vLLM。
- 架构设计文档：`CodeYard_架构设计.md`。

## 目录

```
cmd/        入口：gateway（接入层）、worker（执行）、billing（计费）、autoscaler（按任务量调整执行器数量）、fakellm（假的推理服务）、flowdump（打印消息流）、cyclient（gRPC 命令行客户端）
internal/   全部实现代码，按职责分包
proto/      gRPC 接口定义
gen/        由接口定义生成的代码
deploy/     本地依赖的 docker compose、任务镜像和平台镜像的 Dockerfile、Kubernetes 部署文件（deploy/k8s）
scripts/    端到端演示、集成测试、生成接口代码、打包镜像、部署到本机集群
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
make proto              修改 proto/ 下的接口定义之后，重新生成 gen/ 下的代码
make images             打包镜像：codeyard-platform（平台进程）、codeyard-sandbox（任务代码运行的环境）
make test-k8s           连接本机的 kind 集群，在真实的 Kubernetes 上测试任务 pod（先 make deploy-kind）
make deploy-kind        部署到本机的 kind 集群并跑一遍端到端演示（需要 kind 和 kubectl）
```

演示和测试用的是自带的假模型（`cmd/fakellm`）。换成真实模型时，启动接入层之前设置这几个环境变量：
`LLM_BASE_URL`（OpenAI 兼容接口的地址）、`DEFAULT_MODEL`（模型名）、`LLM_API_KEY`（需要时）、
`CONTEXT_WINDOW`（模型的上下文窗口，要和模型实际的一致，平台按它决定何时压缩对话）。
vLLM 要带上 `--enable-auto-tool-choice --tool-call-parser hermes` 启动，否则它会拒绝带工具的请求。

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

## 部署到 Kubernetes

部署文件在 `deploy/k8s/`，每个文件开头有说明。本机验证：

```
make deploy-kind        建集群（第一次）、打包镜像、部署、等待就绪、跑一遍端到端演示
bash scripts/scale-test.sh   提交一批任务，看执行器的数量随任务量增减
```

- **接入层**两个副本，前面是服务 `codeyard-gateway`（HTTP 8080、gRPC 8081）。会话记录和任务状态都在数据库里，请求转给哪个副本都可以。
  就绪检查查数据库，探活只看进程在不在：数据库临时不可用时副本暂时不接收请求，但不会被重启。
- **执行器**的数量由自动扩缩进程调整：按排队和运行中的任务数算需要几个执行器（每个执行器同时执行 4 个任务），
  任务多时增加，任务量降下来 60 秒之后减少，最少 1 个、最多 10 个。多个执行器同属一个消费组，一个任务同一时刻只由一个执行器处理。
- **任务在独立的 pod 里执行**：每个会话一个 pod 和一块自己的存储卷。执行器通过 Kubernetes 的接口在 pod 里执行命令，
  执行器所在的节点上不需要有 docker 命令，也不需要存放工作区的目录。同一个会话的前后两个任务可以由不同的执行器、
  在不同的节点上执行，文件都在这块存储卷上。
  任务 pod 不带任何访问平台的凭据、不以 root 运行、没有任何特权；拉取仓库用的凭据只在拉取仓库的那一步出现，不进入任务程序所在的容器。
- **权限**：每个进程用自己的身份运行，只给它工作所需的权限（执行器能创建和操作任务 pod，自动扩缩能修改执行器的数量，其余进程不访问集群接口）。
- **断网**：网络策略拒绝任务 pod 的全部出网流量。它需要集群的网络组件支持并执行网络策略（Calico、Cilium 等）；
  不支持的集群不会拦截，这一点要用 `docs/待改进清单.md` 里 D1 的办法确认。

消息队列和数据库在部署文件里是单节点的，只适合验证和小规模使用。生产环境换成集群外的服务，
改 ConfigMap `codeyard-config` 里的 `KAFKA_BROKERS`、`MYSQL_HOST` 等设置，并把 `KAFKA_REPLICATION_FACTOR` 设为 3。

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

列出任务和批次时，`limit` 是最多返回的条数（默认 100，最多 500），回答里的 `next_before` 不为空表示还有更早的记录，把它作为下一次的 `before` 传回来就能接着取。

## gRPC 接口

接入层同时提供 gRPC 接口，监听 `GRPC_ADDR`（默认 `:8081`，设为 `off` 时不提供）。它和 HTTP 接口是同一份业务的两种传输方式：
校验规则、额度规则、错误代码、事件顺序完全相同。需要强类型的调用方（服务端程序）用 gRPC，脚本和浏览器用 HTTP。

接口定义在 `proto/codeyard/v1/`，两个服务：

| 服务 | 内容 |
|---|---|
| `CodeYard` | 提交、查询、取消任务，用量明细，进度事件流（`WatchEvents`），在会话里发消息，查询会话、批次、额度 |
| `Admin` | 开通租户、发放和吊销密钥、调整额度、设置单价（平台配置了管理口令时才提供） |

- **凭据**：每次调用在元数据里带上 `authorization: Bearer <密钥>`；管理服务带 `x-admin-token`。
- **新建与重复请求**：gRPC 没有 201 和 200 的区别，提交任务和发消息的回答里用 `disposition` 说明（`CREATED` 新建，`ALREADY_EXISTS` 是重复请求、返回第一次的结果）。
- **错误**：状态码加机器可读的错误代码。错误代码与 HTTP 接口的 `error.code` 是同一套，放在状态的 `ErrorInfo` 里（域 `codeyard`）。
  状态码的对应关系：`InvalidArgument` 请求不合法，`Unauthenticated` 凭据无效，`NotFound` 记录不存在或不属于当前租户，
  `AlreadyExists` 幂等键或租户名已被使用，`FailedPrecondition` 任务已经结束或额度上限低于已用额度，
  `Aborted` 会话忙或排队的消息已满，`ResourceExhausted` 额度已用尽，`Internal` 内部错误。
- **进度事件**：`WatchEvents` 是服务端流，每条事件带有序号和种类，内容按种类有固定的结构。带上 `after`（已经收到的最后一个序号）可以从下一号接着收，不重复也不遗漏。
  任务结束且事件全部发完之后，调用正常结束。平台新增了调用方不认识的事件种类时，事件照常带出，内容放在 `rawPayload` 里。
- **健康检查**：标准的 gRPC 健康检查协议（`grpc.health.v1.Health`），按 `codeyard.v1.CodeYard`、`codeyard.v1.Admin` 逐个报告，数据库连不上时报告 `NOT_SERVING`。
- **反射服务**默认开启，可以用 `grpcurl` 不带接口定义文件直接调用。

`cmd/cyclient` 是一个 gRPC 命令行客户端，也是调用方的参考实现：

```
cyclient -addr 127.0.0.1:8081 -key <密钥> submit -instruction "写一个 README"
cyclient -addr 127.0.0.1:8081 -key <密钥> watch <任务>
```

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

## 子智能体

一个任务默认由一个智能体完成。模型认为有可以同时进行、或者需要读很多东西才能得出一个小结论的工作时，可以把它派给子智能体：
子智能体在后台和主智能体在同一个工作区里同时运行，有自己的对话，只把结论交回给主智能体。用不用由模型自己判断。

- 模型有四个工具：`spawn_agent`（派出，写清要做什么）、`send_message`（给它补充要求，或者在它做完之后再给它新任务，它接着原来的对话继续做）、
  `wait_agent`（等它做完并取回结果）、`close_agent`（关闭）。
- 子智能体用和主智能体一样的工具、审批规则和沙箱，但看不到主智能体之前的对话，也没有派出子智能体的工具（不能再往下派）。
  用户只和主智能体对话。
- 子智能体做完的结果自动加进主智能体的对话；主智能体下一步就要用时可以用 `wait_agent` 直接取。
- 上限：同时运行 4 个（`MAX_CONCURRENT_AGENTS`），一个任务里一共派出 16 个（同时运行上限的 4 倍），
  每个子智能体做一次任务最多 30 轮（`MAX_AGENT_TURNS`）、15 分钟（`AGENT_RUNTIME_SECONDS`）。
  子智能体的请求扣的是同一个租户的额度，账目里标明是哪个子智能体用的。
- 几个智能体都改过同一个文件时，子智能体交结果时会提醒主智能体检查；用命令改的文件追踪不到。
- 执行器中断后恢复：做完的子智能体连同对话一起恢复，正在运行的那个记为"结果未知"，由主智能体决定要不要重新派出。

提交任务时可以关掉它：在批次里设 `"allow_subagents": false`，这个批次里的任务只由一个智能体完成，模型看不到派出子智能体的工具。
在进度事件里，子智能体产生的事件多出 `agent`（标识）和 `agent_name` 两个字段；子智能体交回结果时有一条 `agent_report` 事件。
会话的对话记录里，子智能体自己的对话标在 `agent` 字段下。用量明细（`/v1/tasks/:id/usage`）的每一行有 `agent` 字段，主智能体的为空。

## 每轮的工具调用上限

模型一条回复里的工具调用，平台最多保留并执行前 16 个（`MAX_TOOL_CALLS_PER_TURN`）。更小一些的模型偶尔会在一条回复里发出上百个调用，
全部留下的话，这一条回复就会占满模型的上下文窗口，后面的请求都发不出去。超出的调用不执行，也不留在对话里；
模型会收到一条说明，知道有多少个没有执行，把剩下的工作放到后面的轮次。

## 额度

- 每次模型请求之前，worker 预估这次请求的花费并和可用额度比较；不够就不发请求，任务以 `quota_exhausted` 结束。
- 请求之后按实际用量和单价扣减，最多扣到额度上限，可用额度不会是负数。每次扣减有一条 `credits_charged` 进度事件。
- 提交任务时不扣额度；可用额度为零时提交返回 402。
- 用量明细由计费进程异步入账，稍晚于扣减到达。
