#!/usr/bin/env bash
# Run the unit tests on Linux, inside the task image.
#
# Development happens on Windows but the platform runs on Linux: path handling, shells and
# file permissions behave differently there. This compiles every test binary for Linux and runs
# each one in a container that has no network.
#
# Usage: bash scripts/test-linux.sh [packages...]   (default: every package under ./internal/...)
# Requires: Docker, image codeyard-sandbox (docker build -t codeyard-sandbox deploy/sandbox).
set -euo pipefail
cd "$(dirname "$0")/.."
image="${SANDBOX_IMAGE:-codeyard-sandbox}"
out=data/linux-test
rm -rf "$out" && mkdir -p "$out"
for pkg in "$@"; do
  n=$(basename "$pkg")
  GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c -o "$out/$n.test" "$pkg"
done
if [ "$#" -eq 0 ]; then
  for pkg in $(go list ./internal/...); do
    n=$(basename "$pkg")
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c -o "$out/$n.test" "$pkg"
  done
fi
# MSYS (Git Bash) rewrites arguments that look like Unix paths; MSYS_NO_PATHCONV keeps the mount option intact.
MSYS_NO_PATHCONV=1 docker run --rm --network none \
  --mount "type=bind,source=$(pwd -W 2>/dev/null || pwd)/$out,target=/t" "$image" \
  sh -c 'cd /t; for f in *.test; do ./$f -test.count=1 2>&1 | grep -E "^(--- FAIL|FAIL|ok|PASS)" | sed "s|^|$f: |"; done'
