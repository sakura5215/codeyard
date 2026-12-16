#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
if grep -q "global" report.py; then
    echo "report.py 仍在使用 global 关键字"; exit 1
fi
out=$("$PY" report.py)
[ "$out" = "items=3 total=60 rate=0.5" ]
echo "refactor-global: ok"
