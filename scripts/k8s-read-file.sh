#!/usr/bin/env bash
# Print a file from a task's workspace inside the kind cluster.
#
# Usage: bash scripts/k8s-read-file.sh <session id> <path inside the workspace>
#
# Each session's workspace lives on its own volume, and a volume is only mounted while a task is
# running. To read a file afterwards this starts a short-lived pod that mounts that volume, prints
# the file, and goes away. The volume name is derived from the session id the same way the worker
# derives it (internal/sandboxk8s/backend.go).
set -euo pipefail
# 无论读取成功还是失败，临时的 pod 都要删掉。
trap 'kubectl -n "${namespace:-codeyard}" delete pod "${pod:-}" --ignore-not-found --wait=false > /dev/null 2>&1 || true' EXIT
namespace="${CODEYARD_NAMESPACE:-codeyard}"
session="$1"; path="$2"
name="cy-ws-$(printf '%s' "$session" | sha256sum | cut -c1-20)"
pod="codeyard-read-$(date +%s)-$RANDOM"
image="${SANDBOX_IMAGE:-codeyard-sandbox}"
overrides=$(cat <<EOF
{"spec":{"restartPolicy":"Never","containers":[{"name":"read","image":"$image","imagePullPolicy":"IfNotPresent","command":["cat","/workspace/$path"],
"volumeMounts":[{"name":"workspace","mountPath":"/workspace"}]}],
"volumes":[{"name":"workspace","persistentVolumeClaim":{"claimName":"$name"}}]}}
EOF
)
# MSYS (Git Bash) rewrites arguments that look like Unix paths, which would corrupt the paths inside
# the JSON, so that is turned off below. Turning it off also stops it from converting KUBECONFIG,
# so the cluster configuration file is passed in Windows form.
if command -v cygpath > /dev/null 2>&1; then
  kubeconfig="${KUBECONFIG:-$HOME/.kube/config}"
  export KUBECONFIG="$(cygpath -w "$kubeconfig")"
fi
MSYS_NO_PATHCONV=1 kubectl -n "$namespace" run "$pod" --restart=Never --image="$image" \
  --overrides="$overrides" > /dev/null
# Wait until the pod has printed the file, then read what it printed and remove it.
for _ in $(seq 1 90); do
  phase=$(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  case "$phase" in Succeeded|Failed) break;; esac
  sleep 2
done
kubectl -n "$namespace" logs "$pod"
kubectl -n "$namespace" delete pod "$pod" --wait=false > /dev/null
if [ "$phase" != Succeeded ]; then
  echo "读取工作区里的 $path 失败（会话 $session，pod 状态 ${phase:-未知}）" >&2
  exit 1
fi
