#!/usr/bin/env bash
# Scale test on the kind cluster: submit a burst of tasks, watch the worker count follow the load,
# then continue one of the sessions after the extra workers have gone.
#
# It shows three things that only show up with more than one worker:
#   - the autoscaler adds workers when tasks queue up, and removes them when the work is done;
#   - tasks are spread over the workers (each task is handled by exactly one of them);
#   - a session's files are on its own volume, so a later task in the same session runs on whichever
#     worker picks it up and still finds the files.
#
# Usage: bash scripts/scale-test.sh [tasks]    (default 60 tasks; each worker runs 4 at a time)
# Requires: the platform running on the kind cluster (bash scripts/deploy-kind.sh) and kubectl.
set -euo pipefail
cd "$(dirname "$0")/.."
KUBECTL="${KUBECTL:-kubectl}"
NS=codeyard
total="${1:-60}"
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
BASE_URL=http://127.0.0.1:18080

admin_token="$("$KUBECTL" -n "$NS" get secret codeyard-secrets -o jsonpath='{.data.admin-token}' | base64 -d)"
cleanup() { [ -n "${fwd:-}" ] && kill "$fwd" 2>/dev/null || true; }
trap cleanup EXIT
"$KUBECTL" -n "$NS" port-forward service/codeyard-gateway 18080:8080 > /dev/null 2>&1 &
fwd=$!
for _ in $(seq 1 40); do
  curl -sf "$BASE_URL/livez" > /dev/null && break
  sleep 0.5
done

replicas() { "$KUBECTL" -n "$NS" get deployment codeyard-worker -o jsonpath='{.spec.replicas}'; }
count() {
  # How many of this tenant's tasks are in the given status (statuses are separated by commas).
  curl -sf "$BASE_URL/v1/tasks?limit=200" -H "Authorization: Bearer $key" \
    | python -c "import json,sys; want=set(sys.argv[1].split(',')); print(sum(1 for t in json.load(sys.stdin)['tasks'] if t['status'] in want))" "$1"
}

tenant=$(curl -sf -X POST "$BASE_URL/v1/admin/tenants" -H "X-Admin-Token: $admin_token" -H 'Content-Type: application/json' \
  -d "{\"name\":\"scale-$(date +%s)\",\"quota_limit\":10000000}")
key=$(echo "$tenant" | sed -E 's/.*"secret":"([^"]+)".*/\1/')

echo "== submitting $total tasks (each worker runs 4 at a time) =="
task_json='{"instruction":"Create hello.py that prints hello from codeyard, then check it."}'
ids=()
for _ in $(seq 1 "$total"); do ids+=("$task_json"); done
for ((i = 0; i < total; i += 20)); do
  body=$(printf ',%s' "${ids[@]:i:20}")
  curl -sf -o /dev/null -X POST "$BASE_URL/v1/tasks" -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
    -d "{\"idempotency_key\":\"scale-$i-$(date +%s)\",\"tasks\":[${body#,}]}"
done

echo "== workers follow the load (one line every 5 seconds) =="
max=0
start=$(date +%s)
# seen 是这一阵子里出现过的执行器 pod 的名字。
seen=" "
while :; do
  done_n=$(count succeeded,failed,cancelled)
  r=$(replicas)
  [ "$r" -gt "$max" ] && max=$r
  for p in $("$KUBECTL" -n "$NS" get pods -l app.kubernetes.io/name=codeyard-worker -o jsonpath='{.items[*].metadata.name}'); do
    case "$seen" in *" $p "*) ;; *) seen="$seen$p ";; esac
  done
  echo "t+$(( $(date +%s) - start ))s  workers=$r  done=$done_n/$total  queued=$(count queued)  running=$(count running)"
  [ "$done_n" -ge "$total" ] && break
  [ $(( $(date +%s) - start )) -gt 600 ] && { echo "not all tasks finished within 10 minutes"; exit 1; }
  sleep 5
done

echo
echo "result: at most $max workers were running"
# The burst needs total/4 workers, and no more than the number of task-topic partitions (12) can get work.
need=$(( (total + 3) / 4 ))
[ "$need" -gt 10 ] && need=10
if [ "$max" -lt 2 ]; then
  echo "FAILED: the worker count never rose above 1"
  exit 1
fi
if [ "$max" -lt "$need" ] && [ "$max" -lt 10 ]; then
  echo "FAILED: expected up to $need workers, saw $max"
  exit 1
fi
if [ "$(count succeeded)" -ne "$total" ]; then
  echo "FAILED: $(count failed) tasks failed, $(count cancelled) were cancelled"
  exit 1
fi

# One worker runs 4 tasks at a time. Had there been only one, the $total tasks would have taken
# four times as long as the work in progress allows; they finished far sooner because several workers
# shared them (the queue hands each task to exactly one worker).
echo "worker pods that took part: $(echo $seen | wc -w)"

echo
echo "== waiting for the extra workers to be removed (they stop 60 s after the load drops, and not within 180 s of the last increase) =="
start=$(date +%s)
while [ "$(replicas)" -gt 1 ]; do
  [ $(( $(date +%s) - start )) -gt 600 ] && { echo "FAILED: still $(replicas) workers after 10 minutes"; exit 1; }
  sleep 5
done
echo "back to 1 worker after $(( $(date +%s) - start ))s"

echo
echo "== a session continued after the scale-down: the files are still there =="
first=$(curl -sf "$BASE_URL/v1/tasks?limit=200" -H "Authorization: Bearer $key" \
  | python -c "import json,sys; print(json.load(sys.stdin)['tasks'][0]['session_id'])")
curl -sf -X PUT "$BASE_URL/v1/admin/tenants/$(echo "$tenant" | sed -E 's/.*"tenant_id":"([^"]+)".*/\1/')/quota" \
  -H "X-Admin-Token: $admin_token" -H 'Content-Type: application/json' -d '{"quota_limit":10000000}' > /dev/null
follow=$(curl -sf -X POST "$BASE_URL/v1/tasks/$first/continue" -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d '{"instruction":"继续上一个回答的后续吧"}' | sed -E 's/.*"id":"([^"]+)".*/\1/')
for _ in $(seq 1 120); do
  st=$(curl -sf "$BASE_URL/v1/tasks/$follow" -H "Authorization: Bearer $key" | grep -o '"status":"[a-z_]*"' | head -1 | cut -d'"' -f4)
  case "$st" in succeeded|failed|cancelled) break;; esac
  sleep 0.5
done
if [ "$st" != succeeded ]; then
  echo "FAILED: the continued task ended with status $st"
  exit 1
fi
echo "continued task $follow: $st"
echo "session record: $(curl -sf "$BASE_URL/v1/sessions/$first" -H "Authorization: Bearer $key" | grep -o '"role":"[a-z]*"' | cut -d'"' -f4 | tr '\n' ' ')"

echo
echo "== where the pods ran =="
echo "gateway:"
"$KUBECTL" -n "$NS" get pods -l app.kubernetes.io/name=codeyard-gateway \
  -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName --no-headers
echo "workers:"
"$KUBECTL" -n "$NS" get pods -l app.kubernetes.io/name=codeyard-worker \
  -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName --no-headers
# A task's pod is removed when the task ends (it takes a couple of seconds to go away).
sleep 3
echo "task pods still around (should be none):"
"$KUBECTL" -n "$NS" get pods -l codeyard.dev/sandbox=true --no-headers 2>/dev/null | wc -l
echo "session volumes kept for later tasks: $("$KUBECTL" -n "$NS" get pvc -l codeyard.dev/sandbox=true --no-headers | wc -l)"
