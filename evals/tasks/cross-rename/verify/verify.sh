#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
cd "$(dirname "$0")"
out=$("$PY" api.py)
[ "$out" = "data: [1, 2, 3]" ]
grep -q "def fetch_data" helper.py
grep -q "fetch_data" api.py
if grep -rn "get_data" --include="*.py" .; then
    echo "旧名字 get_data 仍然存在"; exit 1
fi
echo "cross-rename: ok"
