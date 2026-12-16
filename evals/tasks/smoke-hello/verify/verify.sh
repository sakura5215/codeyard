#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
out=$("$PY" hello.py)
echo "$out" | grep -q "hello from codeyard"
echo "smoke-hello: ok"
