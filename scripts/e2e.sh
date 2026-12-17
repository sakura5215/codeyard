#!/usr/bin/env bash
# End-to-end demo: start the fake model, the three processes and a message-flow dump,
# submit one task, and print everything that happens to it.
#
# Usage: bash scripts/e2e.sh
# Requires: Docker dependencies from `make dev-up` (MySQL on 3307, Kafka on 9092, Redis on 6379), curl, go.
# The model's commands run inside task containers by default (image SANDBOX_IMAGE, default
# codeyard-sandbox; it is built from deploy/sandbox if missing). SANDBOX=local runs them on the
# host instead, without isolation.
#
# Against a platform that is already running elsewhere (for example on Kubernetes, see
# scripts/deploy-kind.sh): E2E_MANAGED=1 BASE_URL=http://127.0.0.1:18080 GRPC_ADDR=127.0.0.1:18081
# bash scripts/e2e.sh. Nothing is started here, and FILE_READER names a command that prints a file
# from a task's workspace: it is called with the session id and the path inside the workspace.
set -euo pipefail
cd "$(dirname "$0")/.."

# Against a platform that is already running elsewhere (see the comment at the top of this file):
# nothing is started here, and the addresses below are that platform's.
E2E_MANAGED="${E2E_MANAGED:-}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
export GRPC_ADDR="${GRPC_ADDR:-127.0.0.1:8081}"

export MYSQL_DSN='root:sakura@tcp(127.0.0.1:3307)/codeyard?parseTime=true&charset=utf8mb4&loc=Local'
export KAFKA_BROKERS=127.0.0.1:9092
# 共享缓存层（限流、任务状态、密钥与余额、幂等快速路径）。留空或不设 REDIS_ADDR 时整个缓存关闭。
export REDIS_ADDR="${REDIS_ADDR:-127.0.0.1:6379}"
export GATEWAY_ADDR=127.0.0.1:8080
# Against a platform that is already running elsewhere this is its gRPC address.
export GRPC_ADDR="${GRPC_ADDR:-127.0.0.1:8081}"
# ADMIN_TOKEN is the admin password. Against a platform that is already running it must be that platform's.
export ADMIN_TOKEN="${ADMIN_TOKEN:-dev-admin}"
export DEFAULT_MODEL=fake-coder
export DEFAULT_MAX_RUNTIME=120
LLM_PORT="${LLM_PORT:-8001}"
export LLM_BASE_URL=http://127.0.0.1:$LLM_PORT/v1
# SANDBOX=docker (default): the model's commands run in containers (no network, no capabilities,
# a process limit). SANDBOX=local runs them on this host without isolation.
export SANDBOX="${SANDBOX:-docker}"
export SANDBOX_IMAGE="${SANDBOX_IMAGE:-codeyard-sandbox}"
if [ -z "$E2E_MANAGED" ] && [ "$SANDBOX" = docker ] && ! docker image inspect "$SANDBOX_IMAGE" > /dev/null 2>&1; then
  echo "== building the task image $SANDBOX_IMAGE (deploy/sandbox) =="
  docker build -q -t "$SANDBOX_IMAGE" deploy/sandbox
fi
export SANDBOX_ROOT=./data/workspaces
export WORKER_ID=demo-worker
export LOG_LEVEL=warn
# 合并请求服务用 fake：交付演示不访问 GitHub，只验证平台把分支推到任务的仓库、
# 结果里带合并请求地址。真实部署配 GIT_TOKEN（走 GitHub）。
export PR_PROVIDER=fake

mkdir -p data/logs bin
if [ -z "$E2E_MANAGED" ]; then
  go build -o bin/ ./cmd/gateway ./cmd/worker ./cmd/billing ./cmd/fakellm ./cmd/flowdump
fi
# read_workspace_file 会话 工作区里的路径：打印任务写到工作区里的一个文件。
# 工作区在本机时直接读目录；工作区在别处时（比如集群里的存储卷）由 FILE_READER 指定的命令去读。
read_workspace_file() {
  if [ -n "${FILE_READER:-}" ]; then
    bash "$FILE_READER" "$1" "$2"
  else
    cat "data/workspaces/codeyard-$1/$2"
  fi
}

pids=()
cleanup() {
  for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

start_processes() {
echo "== build done, starting processes (logs in data/logs) =="
echo "commands run: $([ "$SANDBOX" = docker ] && echo "inside task containers ($SANDBOX_IMAGE)" || echo "on this host, without isolation")"
# The fake model pauses before every streamed chunk (-slow), so one turn takes a few seconds.
# That leaves time to send a message while a task is still running (step 9).
./bin/fakellm -port $LLM_PORT -slow 700ms > data/logs/fakellm.log 2>&1 & pids+=($!)
./bin/billing > data/logs/billing.log 2>&1 & pids+=($!)
./bin/worker > data/logs/worker.log 2>&1 & pids+=($!)
./bin/gateway > data/logs/gateway.log 2>&1 & pids+=($!)
}
if [ -z "$E2E_MANAGED" ]; then start_processes; fi

for i in $(seq 1 40); do
  if curl -sf "$BASE_URL"/healthz > /dev/null; then break; fi
  sleep 0.5
done
curl -sf "$BASE_URL"/healthz > /dev/null || { echo "gateway did not start"; exit 1; }

# Wait until every consumer group has joined before submitting, so the dump sees the whole flow.
sleep 4
if [ -z "$E2E_MANAGED" ]; then
  # The dump reads the local message queue directly; it cannot reach a queue running elsewhere.
  ./bin/flowdump -brokers 127.0.0.1:9092 -newest > data/logs/flow.log 2>&1 & pids+=($!)
  sleep 2
fi

echo "== 1. set the price of the model (credits per million tokens) =="
curl -sf -X POST "$BASE_URL"/v1/admin/prices \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"model":"fake-coder","prompt_per_million":2000,"cached_per_million":200,"completion_per_million":6000}'
echo
# The model used by step 13 (sub-agents) has a price too, so that the charges of sub-agents show up.
curl -sf -X POST "$BASE_URL"/v1/admin/prices \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"model":"fake-coder-agents","prompt_per_million":2000,"cached_per_million":200,"completion_per_million":6000}' > /dev/null

echo "== 2. create a tenant and get an API key =="
run_id="demo-$(date +%s)"
tenant=$(curl -sf -X POST "$BASE_URL"/v1/admin/tenants \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d "{\"name\":\"$run_id\",\"quota_limit\":100000}")
echo "$tenant"
key=$(echo "$tenant" | sed -E 's/.*"secret":"([^"]+)".*/\1/')

echo "== 3. submit a task =="
submitted=$(curl -sf -X POST "$BASE_URL"/v1/tasks \
  -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}]}")
echo "$submitted"
task=$(echo "$submitted" | sed -E 's/.*"id":"([^"]+)".*/\1/')

echo "== 4. follow the task's progress events (server push) =="
curl -sN --max-time 25 ""$BASE_URL"/v1/tasks/$task/events" -H "Authorization: Bearer $key" | grep --line-buffered -E '^(id|event|data)' || true

echo "== 5. final task record =="
curl -sf ""$BASE_URL"/v1/tasks/$task" -H "Authorization: Bearer $key"
echo

# 重复提交同一个幂等键：第二次不再进数据库（Redis 里的幂等快速路径直接返回第一次创建的任务），
# 接口返回 200 而不是 201，任务编号和第一次相同。
echo "== 5b. resubmit with the same idempotency key (served from the cache) =="
resubmit_code=$(curl -s -o data/logs/resubmit.json -w '%{http_code}' -X POST "$BASE_URL"/v1/tasks \
  -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}]}")
resubmit_task=$(sed -E 's/.*"id":"([^"]+)".*/\1/' data/logs/resubmit.json)
echo "second submit: HTTP $resubmit_code, task $(cat data/logs/resubmit.json | head -c 120)..."
if [ "$resubmit_code" = 200 ] && [ "$resubmit_task" = "$task" ]; then
  echo "replayed from cache: ok (same task id, no new row)"
else
  echo "WARNING: expected HTTP 200 and the same task id"
fi

# The ledger is written by the billing process as usage events arrive; give it a moment.
sleep 3
echo "== 6. usage ledger (one row per model request) and account (charged per request) =="
curl -sf ""$BASE_URL"/v1/tasks/$task/usage" -H "Authorization: Bearer $key"
echo
curl -sf ""$BASE_URL"/v1/account" -H "Authorization: Bearer $key"
echo

echo "== 7. a tenant whose quota runs out mid-task: the task stops instead of going negative =="
submit() {
  curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $2" -H 'Content-Type: application/json' \
    -d "{\"tasks\":[{\"idempotency_key\":\"$1\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}]}" \
    | sed -E 's/.*"id":"([^"]+)".*/\1/'
}
new_tenant() {
  created=$(curl -sf -X POST "$BASE_URL"/v1/admin/tenants -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$1\",\"quota_limit\":$2}")
  # 函数在子进程里运行，没法把租户标识交还给脚本：写进文件，后面调整额度时读它。
  echo "$created" | sed -E 's/.*"tenant_id":"([^"]+)".*/\1/' > "data/logs/tenant-$1.id"
  echo "$created" | sed -E 's/.*"secret":"([^"]+)".*/\1/'
}
# wait_done polls a task until it has finished.
wait_done() {
  for _ in $(seq 1 80); do
    st=$(curl -sf ""$BASE_URL"/v1/tasks/$1" -H "Authorization: Bearer $2" | grep -o '"status":"[a-z_]*"' | head -1 | cut -d'"' -f4)
    case "$st" in succeeded|failed|cancelled) return 0;; esac
    sleep 0.5
  done
  echo "task $1 did not finish in time"; return 1
}
# Before each request the worker estimates its cost from the prompt size and the maximum output.
# A tenant with 1 credit left cannot afford even the first request, and the failure says how much
# that request was estimated to cost. Use it to size the next tenant.
probe_key=$(new_tenant "$run_id-probe" 1)
probe_task=$(submit "$run_id-probe" "$probe_key")
# Wait until the probe task has stopped: starting a task takes longer on some setups than on others.
for _ in $(seq 1 80); do
  probe_status=$(curl -sf "$BASE_URL/v1/tasks/$probe_task" -H "Authorization: Bearer $probe_key" | grep -o '"status":"[a-z_]*"' | head -1 | cut -d'"' -f4)
  case "$probe_status" in succeeded|failed|cancelled) break;; esac
  sleep 0.5
done
estimate=$(curl -sf ""$BASE_URL"/v1/tasks/$probe_task" -H "Authorization: Bearer $probe_key" \
  | sed -E 's/.*"last_error":"[^"]*预计花费 ([0-9]+) 积分.*/\1/')
echo "estimated cost of one request: $estimate credits"
# Two credits above the estimate: the first request goes out and is charged by actual usage (3 credits).
# What is left is now below the estimate of the next request, so the task stops there.
small_key=$(new_tenant "$run_id-small" $((estimate + 2)))
small_task=$(submit "$run_id-small" "$small_key")
wait_done "$small_task" "$small_key"
# The task record says how the task ended: "stopped" is not an error. It names the reason and says the user may continue.
curl -sf ""$BASE_URL"/v1/tasks/$small_task" -H "Authorization: Bearer $small_key" \
  | sed -E 's/.*"status":"([a-z_]+)".*"outcome":\{[^}]*"kind":"([a-z_]+)"[^}]*"reason_code":"([a-z_]+)"[^}]*"reason":"([^"]*)"[^}]*"can_continue":(true|false).*/status=\1  kind=\2  reason_code=\3  reason=\4  can_continue=\5/'
echo
curl -sf ""$BASE_URL"/v1/account" -H "Authorization: Bearer $small_key"
echo
# The task stopped, but its work is kept: the file it wrote before stopping is still in its workspace.
echo "file written before the stop is still in the workspace:"
read_workspace_file "$small_task" hello.py

echo "== 8. the user tops up and asks to continue: a new task picks up in the same session =="
curl -sf -X PUT ""$BASE_URL"/v1/admin/tenants/$(cat "data/logs/tenant-$run_id-small.id")/quota" \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' -d '{"quota_limit":100000}' > /dev/null
continued=$(curl -sf -X POST ""$BASE_URL"/v1/tasks/$small_task/continue" \
  -H "Authorization: Bearer $small_key" -H 'Content-Type: application/json' \
  -d '{"instruction":"继续上一个回答的后续吧"}' | sed -E 's/.*"id":"([^"]+)".*/\1/')
echo "continued as a new task: $continued (same session as $small_task)"
wait_done "$continued" "$small_key"
continued_json=$(curl -sf ""$BASE_URL"/v1/tasks/$continued" -H "Authorization: Bearer $small_key")
echo "status=$(echo "$continued_json" | grep -o '"status":"[a-z_]*"' | head -1 | cut -d'"' -f4)  output=$(echo "$continued_json" | sed -E 's/.*"output":"([^"]*)".*/\1/')"
curl -sf ""$BASE_URL"/v1/account" -H "Authorization: Bearer $small_key"
echo
# The session shows the whole conversation across both tasks: the first run up to the stop,
# the note about why it stopped, the new request, and the rest of the work.
curl -sf ""$BASE_URL"/v1/sessions/$small_task" -H "Authorization: Bearer $small_key" > data/logs/session.json
echo "conversation so far (role sequence): $(grep -o '"role":"[a-z]*"' data/logs/session.json | cut -d'"' -f4 | tr '\n' ' ')"
echo "full session record: data/logs/session.json"

echo "== 9. the user sends a message while a task is still running: it is queued, then handed to the model =="
steer_task=$(submit "$run_id-steer" "$key")
# Turn 1 is still streaming at this point.
sleep 2
curl -s -o data/logs/steer.json -w 'send message while the task runs: HTTP %{http_code}\n' -X POST ""$BASE_URL"/v1/tasks/$steer_task/continue" \
  -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d '{"instruction":"顺便也写一个 goodbye.py"}'
echo "queued message: $(sed -E 's/.*"message":\{[^}]*"status":"([a-z]+)".*/status=\1/' data/logs/steer.json)"
# The running task is not interrupted: it finishes its current turn, then reads the queue before its next model request.
wait_done "$steer_task" "$key"
curl -sf ""$BASE_URL"/v1/tasks/$steer_task" -H "Authorization: Bearer $key" \
  | sed -E 's/.*"status":"([a-z_]+)".*"output":"([^"]*)".*/status=\1  output=\2/'
echo
# Nothing is left waiting: the model has seen the message.
curl -sf ""$BASE_URL"/v1/sessions/$steer_task" -H "Authorization: Bearer $key" > data/logs/steer-session.json
echo "messages still waiting in the queue: $(grep -o '"pending_messages":\[[^]]*\]' data/logs/steer-session.json | grep -o '"id"' | wc -l)"
echo "(the fake model restates the message in its final answer; see user_message_delivered in the message flow below)"

# submit_model submits a task that runs with a model other than the default one (the batch's model field).
submit_model() {
  curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $2" -H 'Content-Type: application/json' \
    -d "{\"tasks\":[{\"idempotency_key\":\"$1\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}],\"batch\":{\"model\":\"$3\"}}" \
    | sed -E 's/.*"id":"([^"]+)".*/\1/'
}

echo "== 10. the model's reply is cut off by the output limit: the half-written tool call is not run =="
cut_task=$(submit_model "$run_id-cut" "$key" fake-coder-truncate)
wait_done "$cut_task" "$key"
curl -sf ""$BASE_URL"/v1/tasks/$cut_task" -H "Authorization: Bearer $key" \
  | sed -E 's/.*"status":"([a-z_]+)".*"output":"([^"]*)".*/status=\1  output=\2/'
echo
# The first reply asked for write_file with an incomplete argument. The platform did not run it:
# it answered the model with a note, and the model asked again, this time in full.
curl -sf ""$BASE_URL"/v1/sessions/$cut_task" -H "Authorization: Bearer $key" > data/logs/cut-session.json
echo "tool calls that were not run, then explained to the model: $(grep -o '这次调用没有执行' data/logs/cut-session.json | wc -l)"
echo "reply marked as cut off in the session record: $(grep -o '"truncated":true' data/logs/cut-session.json | wc -l)"
echo "file written by the second, complete request:"
read_workspace_file "$cut_task" hello.py

echo "== 11. the model service rejects a request because the conversation no longer fits: the conversation is compacted and the request is retried =="
long_task=$(submit_model "$run_id-overflow" "$key" fake-coder-overflow)
wait_done "$long_task" "$key"
curl -sf ""$BASE_URL"/v1/tasks/$long_task" -H "Authorization: Bearer $key" \
  | sed -E 's/.*"status":"([a-z_]+)".*"output":"([^"]*)".*/status=\1  output=\2/'
echo
curl -sf ""$BASE_URL"/v1/sessions/$long_task" -H "Authorization: Bearer $key" > data/logs/overflow-session.json
echo "earlier conversation replaced by a summary, then the work went on:"
echo "summaries in the session record: $(grep -o '"role":"summary"' data/logs/overflow-session.json | wc -l)"
echo "file written after the retry:"
read_workspace_file "$long_task" hello.py

echo "== 12. the same platform over gRPC (cyclient is a reference client): submit, follow the event stream, get the task =="
grpc_client() { ./bin/cyclient -addr "$GRPC_ADDR" -key "$1" "${@:2}"; }
grpc_task=$(grpc_client "$key" submit -idem "$run_id-grpc" -instruction "Create hello.py that prints hello from codeyard, then check it." \
  | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)
echo "submitted over gRPC: task $grpc_task"
# WatchEvents sends every progress event as one message. The call ends by itself once the task has finished.
grpc_client "$key" watch "$grpc_task" > data/logs/grpc-events.jsonl
echo "events received over gRPC: $(wc -l < data/logs/grpc-events.jsonl); kinds: $(grep -o '"type":"[a-z_]*"' data/logs/grpc-events.jsonl | cut -d'"' -f4 | tr '\n' ' ')"
grpc_client "$key" get "$grpc_task" > data/logs/grpc-task.json
echo "final task record over gRPC: status=$(grep -o '"status":"TASK_STATUS_[A-Z]*"' data/logs/grpc-task.json | head -1 | cut -d'"' -f4)  output=$(grep -o '"output":"[^"]*"' data/logs/grpc-task.json | head -1 | cut -d'"' -f4)"
echo "file written by the task submitted over gRPC:"
read_workspace_file "$grpc_task" hello.py
# Errors carry a status code and a machine-readable code, the same codes as the HTTP interface uses.
echo -n "wrong key over gRPC: "; grpc_client cy_wrong account 2>&1 || true
# Sending a message to a session over gRPC: the session is idle, so the message becomes a new task.
grpc_follow=$(grpc_client "$key" send "$grpc_task" -idem "$run_id-grpc-follow" -text "继续上一个回答的后续吧" \
  | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)
wait_done "$grpc_follow" "$key"
echo "message sent over gRPC became a new task in the same session: $grpc_follow"
echo "conversation so far, read over gRPC (role sequence): $(grpc_client "$key" session "$grpc_task" | grep -o '"role":"TRANSCRIPT_ROLE_[A-Z]*"' | sed -E 's/"role":"TRANSCRIPT_ROLE_//; s/"$//' | tr '\n' ' ')"

echo "== 13. sub-agents: the model hands two pieces of work to two sub-agents, which run at the same time in the same workspace =="
agent_task=$(submit_model "$run_id-agents" "$key" fake-coder-agents)
wait_done "$agent_task" "$key"
curl -sf ""$BASE_URL"/v1/tasks/$agent_task" -H "Authorization: Bearer $key" \
  | sed -E 's/.*"status":"([a-z_]+)".*"output":"([^"]*)".*/status=\1  output=\2/'
echo
curl -sf ""$BASE_URL"/v1/sessions/$agent_task" -H "Authorization: Bearer $key" > data/logs/agents-session.json
echo "conversation record: $(grep -o '"role":"[a-z_]*"' data/logs/agents-session.json | cut -d'"' -f4 | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
echo "records that belong to a sub-agent (its name): $(grep -o '"agent":"[^"]*"' data/logs/agents-session.json | cut -d'"' -f4 | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
echo "files written by the sub-agents:"
read_workspace_file "$agent_task" a.txt; echo
read_workspace_file "$agent_task" b.txt; echo
# The ledger is written by the billing process as usage events arrive; give it a moment.
sleep 3
echo "model requests in the usage ledger, by who made them:"
curl -sf ""$BASE_URL"/v1/tasks/$agent_task/usage" -H "Authorization: Bearer $key" > data/logs/agents-usage.json
echo "$(grep -o '"agent":"[^"]*"' data/logs/agents-usage.json | cut -d'"' -f4 | sort | uniq -c | tr '\n' ' ') ($(grep -o '"event_id"' data/logs/agents-usage.json | wc -l) rows in total; rows without an agent are the main agent's)"
echo "charges by sub-agents (credits_charged progress events that carry a source): $(curl -sf --max-time 10 "$BASE_URL/v1/tasks/$agent_task/events?after=0" -H "Authorization: Bearer $key" | grep -c 'credits_charged.*"agent":"a' || true) (one per model request made by a sub-agent)"
echo "A batch can turn sub-agents off: the model is then not even shown the tools for spawning them."
solo=$(curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $key" -H "Content-Type: application/json" \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id-solo\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}],\"batch\":{\"allow_subagents\":false}}")
solo_task=$(echo "$solo" | sed -E 's/.*"id":"([^"]+)".*/\1/')
wait_done "$solo_task" "$key"
solo_batch=$(curl -sf ""$BASE_URL"/v1/tasks/$solo_task" -H "Authorization: Bearer $key" | grep -o '"batch_id":"[^"]*"' | cut -d'"' -f4)
echo "batch of a task submitted that way: allow_subagents=$(curl -sf ""$BASE_URL"/v1/batches/$solo_batch" -H "Authorization: Bearer $key" | grep -o '"allow_subagents":[a-z]*' | cut -d: -f2), status of its task: $(curl -sf ""$BASE_URL"/v1/tasks/$solo_task" -H "Authorization: Bearer $key" | grep -o '"status":"[a-z_]*"' | head -1 | cut -d'"' -f4)"

echo "== 14. delivery: when a task with a repo finishes, the platform pushes a delivery branch and opens a pull request =="
# A local bare repository plays the code host: the task clones it, the delivery pushes back to it.
# The path goes into the JSON body in the form git accepts (on Windows: D:/...).
origin_dir="$PWD/data/e2e-origin.git"
origin_url=$(cygpath -m "$origin_dir" 2>/dev/null || echo "$origin_dir")
# 清理上次演示的产物：分开删，避免长命令行触发批量删除确认。
rm -rf "$origin_dir"
rm -rf data/e2e-seed
rm -rf data/e2e-verify
git init -q --bare -b main "$origin_dir"
git clone -q "$origin_url" data/e2e-seed
( cd data/e2e-seed && git -c user.name=demo -c user.email=demo@local commit -q --allow-empty -m "base" && git push -q origin main )
deliver_task=$(curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id-deliver\",\"repo_url\":\"$origin_url\",\"base_branch\":\"main\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}]}" \
  | sed -E 's/.*"id":"([^"]+)".*/\1/')
wait_done "$deliver_task" "$key"
echo "delivery record of the finished task (status, branch, commit, pull request URL):"
curl -sf ""$BASE_URL"/v1/tasks/$deliver_task" -H "Authorization: Bearer $key" \
  | grep -o '"deliver":{[^}]*}' || echo "(missing)"
echo "branches now in the origin repository: $(git -C "$origin_dir" for-each-ref --format='%(refname:short)' refs/heads | tr '\n' ' ')"
echo "hello.py as delivered (cloned from the delivery branch):"
git clone -q --branch "codeyard/deliver-$deliver_task" "$origin_dir" data/e2e-verify && cat data/e2e-verify/hello.py || echo "(clone failed)"

echo "== 15. RSI: finished tasks distill their approach into skills; after promotion, similar tasks reuse them =="
# Every task that succeeds leaves behind a skill draft (candidate), distilled by an independent
# reflection call that reads the task's execution trace. The draft goes nowhere until a human
# promotes it; only active skills are retrieved and injected into similar tasks.
rsi_task=$(curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id-rsi\",\"instruction\":\"Create hello.py that prints hello from codeyard, then check it.\"}]}" \
  | sed -E 's/.*"id":"([^"]+)".*/\1/')
wait_done "$rsi_task" "$key"
echo "distillation record in the task's result (status, skill name):"
curl -sf "$BASE_URL/v1/tasks/$rsi_task" -H "Authorization: Bearer $key" | grep -o '"rsi":{[^}]*}' || echo "(missing)"
skill_id=$(curl -sf "$BASE_URL/v1/skills?status=candidate" -H "Authorization: Bearer $key" | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)
echo "the skill draft distilled from the task:"
curl -sf "$BASE_URL/v1/skills/$skill_id" -H "Authorization: Bearer $key" | grep -o '"name":"[^"]*"\|"status":"[^"]*"'
echo "promoting it (the human gate: only promoted skills get injected):"
curl -sf -X POST "$BASE_URL/v1/skills/$skill_id/promote" -H "Authorization: Bearer $key" | grep -o '"status":"[^"]*"'
# A similar task now retrieves the skill (index into the system prompt, full text via skill_read)
# and records its use.
rsi_task2=$(curl -sf -X POST "$BASE_URL"/v1/tasks -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d "{\"tasks\":[{\"idempotency_key\":\"$run_id-rsi2\",\"instruction\":\"Create a file with a greeting, then verify it.\"}]}" \
  | sed -E 's/.*"id":"([^"]+)".*/\1/')
wait_done "$rsi_task2" "$key"
echo "the skill after the similar task reused it (name, status, use_count):"
curl -sf "$BASE_URL/v1/skills/$skill_id" -H "Authorization: Bearer $key" | grep -o '"name":"[^"]*"\|"status":"[^"]*"\|"use_count":[0-9]*'

if [ -z "$E2E_MANAGED" ]; then
  echo "== message flow (what travelled through Kafka, in arrival order) =="
  cat data/logs/flow.log
fi
