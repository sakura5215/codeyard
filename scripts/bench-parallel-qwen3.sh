#!/usr/bin/env bash
# 真实模型（Qwen3-4B / vLLM :8000）并行跑批：每个任务一个 bench 进程。
# 用途：主批次被中断后补跑指定任务；正常评测仍然用 bench-direct.sh（串行）。
# 报告每个任务一份：evals/results/p-<任务名>.json，跑完由合并脚本汇总。
set -uo pipefail
cd "$(dirname "$0")/.."

go build -o bin/bench.exe ./cmd/bench || exit 1

TASKS=(
  cross-rename cross-shape fix-counter fix-reverse refactor-dup refactor-extract test-calc
  smoke-hello test-stack test-triangle write-calc write-config write-stack
)

# 压缩关闭的对比批跑之前不要重跑主批（曾经把第一版基线数据覆盖掉）。
if [ -z "${1:-}" ]; then
run_one() {
  local name="$1"
  BENCH_NO_FAKE=1 ./bin/bench.exe -mode direct -model qwen3-4b-instruct \
    -llm http://127.0.0.1:8000/v1 -context-window 4096 \
    -filter "$name" -label "p-$name" > "data/logs/bench-p-$name.log" 2>&1
  echo "done: $name (exit $?)"
}

CONCURRENCY=7
running=0
for name in "${TASKS[@]}"; do
  run_one "$name" &
  running=$((running + 1))
  if [ "$running" -ge "$CONCURRENCY" ]; then
    wait -n
    running=$((running - 1))
  fi
done
wait
echo "== 全部任务跑完 =="
ls -l evals/results/p-*.json 2>/dev/null
fi  # 主批结束

# 压缩关闭的对比批（bench compare 用）：参数 -nocompact 时跑这一组，label 前缀 n-。
if [ "${1:-}" = "-nocompact" ]; then
  running=0
  for name in "${TASKS[@]}"; do
    BENCH_NO_FAKE=1 ./bin/bench.exe -mode direct -model qwen3-4b-instruct \
      -llm http://127.0.0.1:8000/v1 -context-window 4096 -no-compaction \
      -filter "$name" -label "n-$name" > "data/logs/bench-n-$name.log" 2>&1 &
    running=$((running + 1))
    if [ "$running" -ge "$CONCURRENCY" ]; then
      wait -n
      running=$((running - 1))
    fi
  done
  wait
  echo "== 压缩关闭对比批跑完 =="
fi
