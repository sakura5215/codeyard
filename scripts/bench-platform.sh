#!/usr/bin/env bash
# platform 模式的跑批编排（设计见《CodeYard_架构设计.md》2.11 节）：装配环境变量，
# 构建并启动推理服务（fakellm，与真实 vLLM 同位），然后由 bench 自己启动三进程、
# 跑完整链路并做恢复场景。任务结束后 bench 停掉三进程，本脚本停掉 fakellm。
#
#	用法：bash scripts/bench-platform.sh [bench 的参数…]
#	例：bash scripts/bench-platform.sh -filter smoke -label platform-smoke
#	    bash scripts/bench-platform.sh -parallel 4
#
# 依赖：make dev-up 的三个容器在跑（MySQL 3307、Kafka 9092、Redis 6379）；docker、go。
# 接真实模型时改 LLM_BASE_URL（并自己起服务），fakellm 不会被启动的场景留作以后接。
# 验证端口没被占用：8080（gateway）、8081（gRPC）、8001（fakellm）。
set -euo pipefail
cd "$(dirname "$0")/.."

export MYSQL_DSN='root:sakura@tcp(127.0.0.1:3307)/codeyard?parseTime=true&charset=utf8mb4&loc=Local'
export KAFKA_BROKERS=127.0.0.1:9092
export REDIS_ADDR="${REDIS_ADDR:-127.0.0.1:6379}"
export GATEWAY_ADDR="${GATEWAY_ADDR:-127.0.0.1:8080}"
export GRPC_ADDR="${GRPC_ADDR:-127.0.0.1:8081}"
export ADMIN_TOKEN="${ADMIN_TOKEN:-dev-admin}"
export DEFAULT_MODEL="${DEFAULT_MODEL:-fake-coder}"
export DEFAULT_MAX_RUNTIME="${DEFAULT_MAX_RUNTIME:-900}"
LLM_PORT="${LLM_PORT:-8001}"
export LLM_BASE_URL="${LLM_BASE_URL:-http://127.0.0.1:$LLM_PORT/v1}"
# SANDBOX=docker（默认）：命令在任务容器里执行（断网、无特权、限进程数）；local 无隔离，只限开发。
export SANDBOX="${SANDBOX:-docker}"
export SANDBOX_IMAGE="${SANDBOX_IMAGE:-codeyard-sandbox}"
export SANDBOX_ROOT="${SANDBOX_ROOT:-./data/workspaces}"
# 断言在任务结束后由 bench 借同一个工作区执行，这里的根目录必须与 SANDBOX_ROOT 一致（原样传给 bench）。
export WORKSPACE_TTL="${WORKSPACE_TTL:-86400}"
export WORKER_ID=bench-worker
# 恢复场景等多久取决于 WORKER_STUCK_AFTER（默认 90 秒）；要缩短等待时由调用方设置。
export LOG_LEVEL="${LOG_LEVEL:-warn}"

mkdir -p data/logs bin
echo "== building gateway / worker / billing / fakellm / bench =="
go build -o bin/ ./cmd/gateway ./cmd/worker ./cmd/billing ./cmd/fakellm ./cmd/bench
if [ "$SANDBOX" = docker ] && ! docker image inspect "$SANDBOX_IMAGE" >/dev/null 2>&1; then
  echo "== building the task image $SANDBOX_IMAGE (deploy/sandbox) =="
  docker build -q -t "$SANDBOX_IMAGE" deploy/sandbox
fi

# 推理服务与三进程分开管：推理服务是外部依赖（对真实模型就是 vLLM），由本脚本启动和收尾。
pids=()
cleanup() {
  for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT
echo "== starting fakellm (fake model, slow streaming) =="
./bin/fakellm -port "$LLM_PORT" -slow 700ms > "data/logs/bench-fakellm.log" 2>&1 & pids+=($!)

echo "== running bench in platform mode =="
./bin/bench -mode platform \
  -base-url "http://$GATEWAY_ADDR" \
  -bin-dir ./bin \
  -sandbox "$SANDBOX" -workspaces "$SANDBOX_ROOT" \
  -model "$DEFAULT_MODEL" \
  "$@"
