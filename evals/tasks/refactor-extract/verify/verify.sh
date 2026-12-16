#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
grep -q "def parse" stats.py
grep -q "def compute" stats.py
grep -q "def format_result" stats.py
out=$("$PY" stats.py "2,4,6")
[ "$out" = "count=3 total=12 mean=4.0 max=6" ]
"$PY" test_stats.py
echo "refactor-extract: ok"
