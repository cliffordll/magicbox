#!/usr/bin/env bash
# Internal compatibility backend. Operators should use deploy-secure.sh VALUES.yaml.
# Secure NEW installs and updates AFTER the documented per-member migration.
set -Eeuo pipefail
PYTHON_BIN="${PYTHON_BIN:-python3}"
if (($# < 4)); then
  echo "Usage: $0 CONTEXT NAMESPACE RELEASE SECURITY.yaml [VALUES.yaml ...]" >&2
  exit 2
fi
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
context="$1" namespace="$2" release="$3"
export MBOX_ETCD_SECURITY_CONFIG="$4"
shift 4
values=()
for file in "$@"; do values+=(-f "$file"); done
# Helm hooks bypass the post-renderer. Override even explicit user values.
values+=(--set apisix.etcd.preUpgradeJob.enabled=false)
manifest="$(mktemp)"
trap 'rm -f "$manifest"' EXIT
chart="$SCRIPT_DIR/../deploy/mboxgw"
renderer="$SCRIPT_DIR/helm-post-renderer.sh"
unset MBOX_GATEWAY_PINNED_IMAGE
helm template "$release" "$chart" -n "$namespace" "${values[@]}" \
  --post-renderer "$renderer" > "$manifest"
"$PYTHON_BIN" - "$manifest" <<'PY'
import sys, yaml
docs = [d for d in yaml.safe_load_all(open(sys.argv[1], encoding='utf-8')) if d]
configs = [yaml.safe_load(d['data']['security.yaml']) for d in docs
           if d['kind'] == 'ConfigMap' and 'security.yaml' in d.get('data', {})]
if len(configs) != 1 or configs[0]['mode'] != 'secure':
    raise SystemExit('secure-upgrade requires mode: secure')
if not any(d['kind'] == 'StatefulSet' and 'etcd' in d['metadata']['name'] for d in docs):
    raise SystemExit('external etcd requires its owner to initialize and verify auth before a separate gateway upgrade')
PY
"$PYTHON_BIN" "$REPO_ROOT/security/internal/etcd_cluster.py" preflight \
  --manifest "$manifest" --context "$context"
export MBOX_GATEWAY_PINNED_IMAGE="$("$PYTHON_BIN" - "$manifest" <<'PY'
import sys, yaml
docs = list(yaml.safe_load_all(open(sys.argv[1], encoding='utf-8')))
print(next(c['image'] for d in docs if d and d['kind'] == 'Deployment'
           for c in d['spec']['template']['spec']['containers'] if c['name'] == 'apisix'))
PY
)"
# Do not use --wait/--atomic before creating the APISIX account: that would deadlock.
helm upgrade --install "$release" "$chart" -n "$namespace" --kube-context "$context" \
  "${values[@]}" --post-renderer "$renderer" --wait=false
"$PYTHON_BIN" "$REPO_ROOT/security/internal/etcd_cluster.py" bootstrap \
  --manifest "$manifest" --context "$context"
gateway="$("$PYTHON_BIN" - "$manifest" <<'PY'
import sys, yaml
docs = [d for d in yaml.safe_load_all(open(sys.argv[1], encoding='utf-8')) if d]
print(next(d['metadata']['name'] for d in docs if d['kind'] == 'Deployment' and
    d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/name') == 'apisix'))
PY
)"
kubectl --context "$context" -n "$namespace" rollout status "deployment/$gateway" --timeout=5m
