#!/usr/bin/env bash
set -euo pipefail
PY=python3; command -v "$PY" >/dev/null 2>&1 || PY=python
"$PY" fizzbuzz.py > got.txt
"$PY" - > expected.txt <<'PYEOF'
for n in range(1, 101):
    if n % 15 == 0:
        print("FizzBuzz")
    elif n % 3 == 0:
        print("Fizz")
    elif n % 5 == 0:
        print("Buzz")
    else:
        print(n)
PYEOF
diff expected.txt got.txt
echo "fix-fizzbuzz: ok"
