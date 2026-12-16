#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
cd "$(dirname "$0")"
[ -f tests/test_calc.py ] || { echo "tests/test_calc.py 不存在"; exit 1; }
"$PY" -m unittest discover -s tests -v >/dev/null 2>&1 || { echo "模型写的测试在正确实现上没有全部通过"; exit 1; }
cp calc2.py .calc2.orig
cp sabotage/calc2.py calc2.py
if "$PY" -m unittest discover -s tests >/dev/null 2>&1; then
    cp .calc2.orig calc2.py
    echo "测试没有发现破坏版实现（只返回第一个操作数），覆盖无效"; exit 1
fi
cp .calc2.orig calc2.py
rm .calc2.orig
echo "test-calc: ok"
