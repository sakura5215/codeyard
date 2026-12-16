#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
cd "$(dirname "$0")"
grep -q "class Triangle" shapes.py
out=$("$PY" main.py)
echo "$out" | grep -q "^Circle(2): 12.566370614359172$"
echo "$out" | grep -q "^Square(3): 9$"
echo "$out" | grep -Eq "^Triangle\(3, ?4, ?5\): +6(\.0+)?$"
echo "cross-shape: ok"
