#!/usr/bin/env bash
# 评测跑批（direct 模式，设计见《CodeYard_架构设计.md》2.11）：
# 起一个假推理服务，跑 evals/tasks 里的评测任务集，结束后写成功率与 token 效率报告。
#
# 用法：bash scripts/bench-direct.sh [bench 的额外参数]
#   例：LLM_PORT=8101 bash scripts/bench-direct.sh -filter fix
#       bash scripts/bench-direct.sh -no-compaction -label nocomp
# 接真实模型：LLM_BASE_URL=http://<vllm>/v1 MODEL=qwen3-4b bash scripts/bench-direct.sh -model $MODEL -llm $LLM_BASE_URL
#
# direct 模式不依赖 Kafka/MySQL/Redis；默认 SANDBOX=docker 需要本机 Docker 与任务镜像。
set -euo pipefail
cd "$(dirname "$0")/.."

LLM_PORT="${LLM_PORT:-8001}"
export SANDBOX="${SANDBOX:-docker}"
export SANDBOX_IMAGE="${SANDBOX_IMAGE:-codeyard-sandbox}"
if [ "$SANDBOX" = docker ] && ! docker image inspect "$SANDBOX_IMAGE" > /dev/null 2>&1; then
  echo "== building the task image $SANDBOX_IMAGE (deploy/sandbox) =="
  docker build -q -t "$SANDBOX_IMAGE" deploy/sandbox
fi

mkdir -p data/logs bin
go build -o bin/ ./cmd/bench ./cmd/fakellm

FAKE_PID=""
cleanup() { [ -n "$FAKE_PID" ] && kill "$FAKE_PID" 2>/dev/null || true; }
trap cleanup EXIT
if [ -z "${BENCH_NO_FAKE:-}" ]; then
  ./bin/fakellm -port "$LLM_PORT" > data/logs/bench-fakellm.log 2>&1 & FAKE_PID=$!
  sleep 1
fi

exec ./bin/bench -mode direct -model "${MODEL:-fake-coder}" -llm "http://127.0.0.1:$LLM_PORT/v1" "$@"
