#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
"$PY" test_counter.py
echo "fix-counter: ok"
