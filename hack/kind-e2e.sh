#!/usr/bin/env bash
# Bootstraps the e2e environment, then hands off to the Ginkgo/Gomega suite
# under test/e2e/. This mirrors how devspace's own e2e suite works: the
# suite itself never manages cluster lifecycle (see e2e/README.md in
# https://github.com/devspace-sh/devspace/tree/main/e2e - "make sure you
# have a cluster, then run ginkgo"). This script is the "make sure you have
# a cluster" part; test/e2e/ is the "ginkgo" part.
#
# Usage:
#   ./hack/kind-e2e.sh                               # run every scenario
#   ./hack/kind-e2e.sh -ginkgo.focus="ordered"       # run only matching specs
#   KEEP_CLUSTER=1 ./hack/kind-e2e.sh                # leave the cluster running on exit
#
# If a cluster named mongodb-operator-e2e already exists, bootstrap is
# skipped except for rebuilding/reloading images and restarting the
# operator - so iterating with -focus doesn't pay the ~30-40s cluster
# bootstrap cost every time.
set -euo pipefail

CLUSTER_NAME="mongodb-operator-e2e"
OPERATOR_IMAGE="mongodb-operator:dev"
FAKE_MIGRATE_IMAGE="fake-migrate:e2e"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"

log()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
die()  { printf '\033[1;31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }

dump_diagnostics() {
  log "operator logs (last 60 lines)"
  kubectl -n mongodb-operator-system logs deployment/mongodb-operator-controller-manager --tail=60 2>&1 || true
  log "namespaces present at failure time"
  kubectl get namespaces 2>&1 || true
}

cleanup() {
  local exit_code=$?
  if [ "$exit_code" -ne 0 ]; then
    dump_diagnostics
  fi
  if [ "$KEEP_CLUSTER" = "1" ]; then
    log "KEEP_CLUSTER=1 set; leaving cluster '$CLUSTER_NAME' running"
    exit "$exit_code"
  fi
  log "tearing down kind cluster '$CLUSTER_NAME'"
  kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
  exit "$exit_code"
}
trap cleanup EXIT

wait_for() { # <timeout_seconds> <description> <predicate command...>
  local timeout="$1" desc="$2"; shift 2
  local waited=0
  until "$@" >/dev/null 2>&1; do
    waited=$((waited + 2))
    if [ "$waited" -ge "$timeout" ]; then
      die "timed out after ${timeout}s waiting for: $desc"
    fi
    sleep 2
  done
}

# ---------------------------------------------------------------------------
# Bootstrap: skipped (except image refresh) if the cluster already exists.
# ---------------------------------------------------------------------------

log "checking docker is reachable"
if ! docker info >/dev/null 2>&1; then
  open -a OrbStack >/dev/null 2>&1 || true
  wait_for 30 "docker daemon" docker info
fi

log "building operator image ($OPERATOR_IMAGE)"
docker build -t "$OPERATOR_IMAGE" "$ROOT_DIR" >/dev/null

log "building fake-migrate fixture image ($FAKE_MIGRATE_IMAGE)"
docker build -t "$FAKE_MIGRATE_IMAGE" "$ROOT_DIR/test/e2e/fixtures/fake-migrate" >/dev/null

REUSED_CLUSTER=0
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  log "reusing existing kind cluster '$CLUSTER_NAME'"
  kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null
  REUSED_CLUSTER=1
else
  log "creating kind cluster '$CLUSTER_NAME'"
  kind create cluster --name "$CLUSTER_NAME" >/dev/null
  kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null
fi

log "loading images into kind"
kind load docker-image "$OPERATOR_IMAGE" --name "$CLUSTER_NAME" >/dev/null
kind load docker-image "$FAKE_MIGRATE_IMAGE" --name "$CLUSTER_NAME" >/dev/null

log "installing CRDs, namespace, RBAC, and the manager Deployment"
kubectl apply -f "$ROOT_DIR/config/crd/bases/" >/dev/null
kubectl apply -f "$ROOT_DIR/config/manager/namespace.yaml" >/dev/null
kubectl apply -f "$ROOT_DIR/config/rbac/service_account.yaml" >/dev/null
kubectl apply -f "$ROOT_DIR/config/rbac/role.yaml" >/dev/null
kubectl apply -f "$ROOT_DIR/config/rbac/role_binding.yaml" >/dev/null
kubectl apply -f "$ROOT_DIR/config/manager/manager.yaml" >/dev/null
kubectl apply -f "$ROOT_DIR/config/manager/pdb.yaml" >/dev/null
if [ "$REUSED_CLUSTER" = "1" ]; then
  log "restarting operator to pick up the freshly built image"
  kubectl -n mongodb-operator-system rollout restart deployment/mongodb-operator-controller-manager >/dev/null
fi
kubectl -n mongodb-operator-system rollout status deployment/mongodb-operator-controller-manager --timeout=90s

log "deploying shared MongoDB (default namespace, used by every test case)"
kubectl apply -n default -f - >/dev/null <<'EOF'
apiVersion: apps/v1
kind: Deployment
metadata: {name: mongo}
spec:
  replicas: 1
  selector: {matchLabels: {app: mongo}}
  template:
    metadata: {labels: {app: mongo}}
    spec:
      containers:
        - name: mongo
          image: mongo:7
          ports: [{containerPort: 27017}]
---
apiVersion: v1
kind: Service
metadata: {name: mongo}
spec:
  selector: {app: mongo}
  ports: [{port: 27017, targetPort: 27017}]
EOF
kubectl -n default rollout status deployment/mongo --timeout=90s

# ---------------------------------------------------------------------------
# Hand off to the Ginkgo/Gomega suite. Everything from here - namespace
# isolation, scenario logic, assertions - lives in Go under test/e2e/.
# ---------------------------------------------------------------------------

log "running the e2e suite (go test ./test/e2e/...)"
cd "$ROOT_DIR"
# -ginkgo.v (not just go test's own -v) is what makes Ginkgo print
# GinkgoWriter output - e.g. the audit trail dump - for passing specs too,
# not only failing ones.
CGO_ENABLED=0 go test ./test/e2e/... -v -timeout 600s -args -ginkgo.v "$@"
