#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
grep -q "def add_prefix" utils.py
"$PY" test_utils.py
echo "refactor-dup: ok"
