#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
cd "$(dirname "$0")"
[ -f tests/test_triangle.py ] || { echo "tests/test_triangle.py 不存在"; exit 1; }
"$PY" -m unittest discover -s tests -v >/dev/null 2>&1 || { echo "模型写的测试在正确实现上没有全部通过"; exit 1; }
cp triangle.py .triangle.orig
cp sabotage/triangle.py triangle.py
if "$PY" -m unittest discover -s tests >/dev/null 2>&1; then
    cp .triangle.orig triangle.py
    echo "测试没有发现破坏版实现（等边被分成 scalene），覆盖无效"; exit 1
fi
cp .triangle.orig triangle.py
rm .triangle.orig
echo "test-triangle: ok"
