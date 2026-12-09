#!/usr/bin/env bash
# Deploy CodeYard to the local kind cluster and verify it there, end to end.
#
# What it does:
#   1. Create the two-node cluster if it is missing (deploy/kind/kind.yaml).
#   2. Build the images and load them onto the nodes. The nodes pull nothing from the Internet.
#   3. Generate the passwords, apply deploy/k8s/, and wait until everything is ready.
#   4. Run the same end-to-end demo as scripts/e2e.sh, against the platform in the cluster.
#
# Usage: bash scripts/deploy-kind.sh [--skip-build]
#   --skip-build  Do not rebuild the images (after only changing the deployment files).
# Requires: kind, kubectl, docker, curl, go. kind and kubectl must be on PATH (or set KIND, KUBECTL).
set -euo pipefail
cd "$(dirname "$0")/.."
KIND="${KIND:-kind}"
KUBECTL="${KUBECTL:-kubectl}"
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
NS=codeyard

# 1. The cluster.
if ! "$KIND" get clusters 2>/dev/null | grep -qx codeyard; then
  echo "== creating the kind cluster (one control-plane node, one worker node) =="
  "$KIND" create cluster --name codeyard --config deploy/kind/kind.yaml --wait 5m
fi
"$KUBECTL" get nodes

# 2. Images.
if [ "${1:-}" != "--skip-build" ]; then
  bash scripts/build-images.sh --load
fi

# 3. Deploy.
# The passwords are generated once. Re-running this script keeps them, so tasks and tenants survive.
if ! "$KUBECTL" -n "$NS" get secret codeyard-secrets > /dev/null 2>&1; then
  echo "== generating passwords =="
  mysql_password="mysql-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  admin_token="admin-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  "$KUBECTL" apply -f deploy/k8s/00-namespace.yaml
  "$KUBECTL" -n "$NS" create secret generic codeyard-secrets \
    --from-literal=mysql-password="$mysql_password" --from-literal=admin-token="$admin_token"
fi
echo "== applying deploy/k8s/ =="
"$KUBECTL" apply -f deploy/k8s/
# Only for this cluster: the worker runs on the worker node, which carries the label
# codeyard.dev/role=sandbox (deploy/kind/kind.yaml). With both gateway replicas free to sit on any
# node, at least one of them ends up on the other node, so the demo shows a gateway and workers on
# different machines. A real cluster does not need this; to place task pods on particular nodes
# there, set SANDBOX_NODE_SELECTOR in the ConfigMap.
"$KUBECTL" -n "$NS" patch deployment codeyard-worker --type merge \
  -p '{"spec":{"template":{"spec":{"nodeSelector":{"codeyard.dev/role":"sandbox"}}}}}'
# Only for this cluster: let the control-plane node run ordinary workloads too, so that this
# two-node cluster can show a gateway and workers on different machines. kind keeps the usual
# control-plane taint, which reserves that node for the control plane; a real cluster keeps it.
"$KUBECTL" taint node codeyard-control-plane node-role.kubernetes.io/control-plane:NoSchedule- > /dev/null 2>&1 || true

# Settings in the ConfigMap are read when a process starts. Restart the platform processes so that
# they pick up any change made to deploy/k8s since the last run.
for d in codeyard-fakellm codeyard-gateway codeyard-billing codeyard-autoscaler codeyard-worker; do
  "$KUBECTL" -n "$NS" rollout restart "deployment/$d" > /dev/null
done

echo "== waiting for the queue and the database =="
"$KUBECTL" -n "$NS" rollout status statefulset/codeyard-kafka --timeout=300s
"$KUBECTL" -n "$NS" rollout status statefulset/codeyard-mysql --timeout=300s
echo "== waiting for the platform =="
for d in codeyard-fakellm codeyard-gateway codeyard-billing codeyard-autoscaler codeyard-worker; do
  "$KUBECTL" -n "$NS" rollout status "deployment/$d" --timeout=300s
done
"$KUBECTL" -n "$NS" get pods -o wide

# 4. The demo talks to the platform through a local port that is forwarded to the cluster.
admin_token="$("$KUBECTL" -n "$NS" get secret codeyard-secrets -o jsonpath='{.data.admin-token}' | base64 -d)"
# The demo talks to the platform through local ports that are forwarded to the cluster. One forwarded
# connection carries both the HTTP port (18080) and the gRPC port (18081).
cleanup() { [ -n "${fwd:-}" ] && kill "$fwd" 2>/dev/null || true; }
trap cleanup EXIT
"$KUBECTL" -n "$NS" port-forward service/codeyard-gateway 18080:8080 18081:8081 > /dev/null 2>&1 &
fwd=$!
# Wait until both ports answer. For gRPC, a wrong key must be rejected as a wrong key: that shows the
# connection reached the gateway (no answer at all means the forwarded port is not up yet).
for _ in $(seq 1 40); do
  if curl -sf http://127.0.0.1:18080/livez > /dev/null && ./bin/cyclient -addr 127.0.0.1:18081 -key cy_wrong account 2>&1 | grep -qv "Unavailable"; then
    break
  fi
  sleep 0.5
done
curl -sf http://127.0.0.1:18080/livez > /dev/null || { echo "the gateway is not reachable through the forwarded port"; exit 1; }

echo "== running the end-to-end demo against the cluster =="
E2E_MANAGED=1 ADMIN_TOKEN="$admin_token" BASE_URL=http://127.0.0.1:18080 GRPC_ADDR=127.0.0.1:18081 \
  FILE_READER="scripts/k8s-read-file.sh" \
  bash scripts/e2e.sh

echo
echo "== where the pods ran =="
echo "gateway pods:"
"$KUBECTL" -n "$NS" get pods -l app.kubernetes.io/name=codeyard-gateway \
  -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName,PHASE:.status.phase --no-headers
echo "worker pods:"
"$KUBECTL" -n "$NS" get pods -l app.kubernetes.io/name=codeyard-worker \
  -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName,PHASE:.status.phase --no-headers
echo "session volumes kept for the next task (one per session):"
"$KUBECTL" -n "$NS" get pvc -l app.kubernetes.io/name=codeyard-sandbox --no-headers | wc -l
