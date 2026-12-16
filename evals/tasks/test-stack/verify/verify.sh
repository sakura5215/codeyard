#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
cd "$(dirname "$0")"
[ -f tests/test_stack.py ] || { echo "tests/test_stack.py 不存在"; exit 1; }
# 1. 真实现上必须全部通过
"$PY" -m unittest discover -s tests -v >/dev/null 2>&1 || { echo "模型写的测试在正确实现上没有全部通过"; exit 1; }
# 2. 换上破坏版实现（pop/peek 返回栈底），测试必须至少失败一个
cp stack.py .stack.orig
cp sabotage/stack.py stack.py
if "$PY" -m unittest discover -s tests >/dev/null 2>&1; then
    cp .stack.orig stack.py
    echo "测试没有发现破坏版实现（pop 返回了栈底），覆盖无效"; exit 1
fi
cp .stack.orig stack.py
rm .stack.orig
echo "test-stack: ok"
