#!/usr/bin/env bash

set -Eeuo pipefail
umask 077

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$SCRIPT_DIR"
PYTHON_BIN="${PYTHON_BIN:-python3}"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

log() {
  echo
  echo "==> $*"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

resolve_path() {
  "$PYTHON_BIN" - "$1" <<'PY'
import sys
from pathlib import Path

path = Path(sys.argv[1])
if not path.is_absolute():
    path = Path.cwd() / path
print(path.resolve())
PY
}

config_value() {
  "$PYTHON_BIN" - "$CONFIG_FILE" "$1" <<'PY'
import sys
import re
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit(
        "ERROR: PyYAML is required: python3 -m pip install PyYAML"
    ) from exc

path = Path(sys.argv[1])
key = sys.argv[2]
if not path.is_file():
    raise SystemExit(f"ERROR: config file not found: {path}")

root = yaml.safe_load(path.read_text(encoding="utf-8"))
placeholder = re.compile(r"\[\[\s*config\.([A-Za-z_][A-Za-z0-9_.-]*)\s*\]\]")
legacy_placeholder = re.compile(
    r"\{\{\s*config\.([A-Za-z_][A-Za-z0-9_.-]*)\s*\}\}"
)

def lookup(dotted):
    value = root
    for part in dotted.split("."):
        if not isinstance(value, dict) or part not in value:
            raise SystemExit(f"ERROR: missing config value: {dotted}")
        value = value[part]
    return value

def resolve(value, stack=()):
    if not isinstance(value, str):
        return value
    if legacy_placeholder.search(value):
        raise SystemExit(
            f"ERROR: legacy double-brace config reference in {key}; "
            "use [[ config.path ]]"
        )

    def replace(match):
        dotted = match.group(1)
        if dotted in stack:
            raise SystemExit(f"ERROR: cyclic config reference: {dotted}")
        target = resolve(lookup(dotted), (*stack, dotted))
        if isinstance(target, bool):
            return "true" if target else "false"
        if target is None:
            return ""
        if not isinstance(target, (str, int, float)):
            raise SystemExit(f"ERROR: config reference is not scalar: {dotted}")
        return str(target)

    for _ in range(20):
        updated = placeholder.sub(replace, value)
        if updated == value:
            return updated
        value = updated
    raise SystemExit(f"ERROR: config reference did not stabilize: {key}")

value = resolve(lookup(key), (key,))

if isinstance(value, bool):
    print("true" if value else "false")
elif value is None:
    print("")
elif isinstance(value, (str, int, float)):
    print(value)
else:
    raise SystemExit(f"ERROR: config value is not a scalar: {key}")
PY
}

config_list() {
  "$PYTHON_BIN" - "$CONFIG_FILE" "$1" <<'PY'
import sys
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit(
        "ERROR: PyYAML is required: python3 -m pip install PyYAML"
    ) from exc

path = Path(sys.argv[1])
key = sys.argv[2]
value = yaml.safe_load(path.read_text(encoding="utf-8"))
for part in key.split("."):
    if not isinstance(value, dict) or part not in value:
        raise SystemExit(f"ERROR: missing config value: {key}")
    value = value[part]

if isinstance(value, str):
    try:
        value = yaml.safe_load(value)
    except yaml.YAMLError as exc:
        raise SystemExit(
            f"ERROR: config value contains an invalid YAML list: {key}"
        ) from exc

if not isinstance(value, list) or not value:
    raise SystemExit(
        f"ERROR: config value must be a non-empty list or a quoted YAML list: {key}"
    )
for index, item in enumerate(value):
    if not isinstance(item, str) or not item.strip():
        raise SystemExit(f"ERROR: {key}[{index}] must be a non-empty string")
if len(value) != len(set(value)):
    raise SystemExit(f"ERROR: config value contains duplicate nodes: {key}")
for item in value:
    print(item)
PY
}

load_deploy_config() {
  local node_list_output

  require_command "$PYTHON_BIN"
  CONFIG_FILE="$(resolve_path "$CONFIG_FILE")"
  test -f "$CONFIG_FILE" || die "config file not found: $CONFIG_FILE"

  CONFIG_CONTEXT="$(config_value cluster.context)"
  PLATFORM_NAMESPACE="$(config_value cluster.namespaces.platform)"
  WORKER_NAMESPACE="$(config_value cluster.namespaces.worker)"
  GATEWAY_NAMESPACE="$(config_value cluster.namespaces.gateway)"
  UI_NAMESPACE="$(config_value cluster.namespaces.ui)"
  node_list_output="$(config_list cluster.nodes.platform)"
  mapfile -t PLATFORM_NODES <<<"$node_list_output"
  node_list_output="$(config_list cluster.nodes.gateway)"
  mapfile -t GATEWAY_NODES <<<"$node_list_output"
  node_list_output="$(config_list cluster.nodes.worker)"
  mapfile -t WORKER_NODES <<<"$node_list_output"
  PLATFORM_LABEL="$(config_value cluster.node_labels.platform)"
  GATEWAY_LABEL="$(config_value cluster.node_labels.gateway)"
  WORKER_LABEL="$(config_value cluster.node_labels.worker)"
  node_list_output="$(config_list cluster.networks.allowed_service_cidrs)"
  mapfile -t ALLOWED_SERVICE_CIDRS <<<"$node_list_output"
  POD_CIDR="$(config_value cluster.networks.pod)"
  CONTROLLER_REPLICAS="$(config_value ha.controller_replicas)"
  DISPATCHER_REPLICAS="$(config_value ha.dispatcher_replicas)"
  GATEWAY_REPLICAS="$(config_value ha.gateway_replicas)"
  GATEWAY_ETCD_REPLICAS_CONFIG="$(config_value ha.gateway_etcd_replicas)"
  case "$GATEWAY_ETCD_REPLICAS_CONFIG" in
    auto)
      if ((${#GATEWAY_NODES[@]} == 2)); then
        GATEWAY_ETCD_REPLICAS=1
      else
        GATEWAY_ETCD_REPLICAS=3
      fi
      ;;
    1|3)
      GATEWAY_ETCD_REPLICAS="$GATEWAY_ETCD_REPLICAS_CONFIG"
      ;;
    *)
      die "ha.gateway_etcd_replicas must be auto, 1, or 3"
      ;;
  esac
  UI_REPLICAS="$(config_value ha.ui_replicas)"
  WORKER_MIN_REPLICAS="$(config_value ha.worker_min_replicas)"
  WORKER_MAX_REPLICAS_CONFIG="$(config_value ha.worker_max_replicas)"
  REQUIRE_NODE_FAILOVER="$(config_value ha.require_node_failover)"
  case "$REQUIRE_NODE_FAILOVER" in
    true|false) ;;
    *) die "ha.require_node_failover must be true or false" ;;
  esac
  case "$WORKER_MAX_REPLICAS_CONFIG" in
    unlimited)
      # WorkerPool requires maxReplicas. Its CRD caps the field at 10000, so
      # unlimited is represented by the highest value accepted by the API.
      WORKER_MAX_REPLICAS=10000
      WORKER_MAX_REPLICAS_DISPLAY="unlimited (CRD cap 10000)"
      ;;
    *)
      WORKER_MAX_REPLICAS="$WORKER_MAX_REPLICAS_CONFIG"
      WORKER_MAX_REPLICAS_DISPLAY="$WORKER_MAX_REPLICAS_CONFIG"
      ;;
  esac
  GATEWAY_SERVICE_TYPE="$(config_value access.gateway_service_type)"
  GATEWAY_HTTP_NODE_PORT="$(config_value access.gateway_http_node_port)"
  GATEWAY_TLS_NODE_PORT="$(config_value access.gateway_tls_node_port)"
  UI_SERVICE_TYPE="$(config_value access.ui_service_type)"
  SHARED_ROOT="$(config_value storage.shared_root)"
  GATEWAY_ETCD_STORAGE_CLASS="$(config_value gateway_etcd.storage_class)"
  GATEWAY_ETCD_HOST_PATH="$(config_value gateway_etcd.host_path)"
  UI_HOST_PATH="$(config_value ui.host_path)"
  BUSYBOX_IMAGE="$(config_value images.busybox_repository):$(config_value images.busybox_tag)"
  REDIS_ENABLED="$(config_value redis.enabled)"
  if [[ "$REDIS_ENABLED" == true ]]; then
    REDIS_STORAGE_CLASS="$(config_value redis.storage_class)"
    REDIS_HOST_PATH="$(config_value redis.host_path)"
  else
    REDIS_STORAGE_CLASS=""
    REDIS_HOST_PATH=""
  fi

  [[ -n "$CONFIG_CONTEXT" ]] || die "cluster.context is empty"
  if [[ -z "${KUBE_CONTEXT:-}" ]]; then
    KUBE_CONTEXT="$CONFIG_CONTEXT"
  elif [[ "$KUBE_CONTEXT" != "$CONFIG_CONTEXT" ]]; then
    echo "WARNING: --context '$KUBE_CONTEXT' overrides cluster.context '$CONFIG_CONTEXT'." >&2
  fi

  [[ -n "$KUBE_CONTEXT" ]] || die "Kubernetes context is empty"
  [[ -n "$FIELD_MANAGER" ]] || die "field manager is empty"
}

kube() {
  kubectl --context "$KUBE_CONTEXT" "$@"
}

resource_exists() {
  kube get "$1" >/dev/null 2>&1
}

wait_for_endpoints() {
  local namespace="$1"
  local service="$2"
  local attempts="${3:-60}"
  local addresses

  for ((attempt = 1; attempt <= attempts; attempt++)); do
    addresses="$(
      kube -n "$namespace" get endpoints "$service" \
        -o jsonpath='{range .subsets[*].addresses[*]}{.ip}{" "}{end}' \
        2>/dev/null || true
    )"
    if [[ -n "$addresses" ]]; then
      echo "$service endpoints: $addresses"
      return 0
    fi
    sleep 2
  done
  return 1
}

usage() {
  cat <<'EOF'
Usage:
  bash deploy/install.sh [options]

Options:
  --config PATH             Environment config YAML.
                            Default: deploy/config/dev.yaml
  --output-dir PATH         Rendered manifest directory.
                            Default: deploy/rendered/<config-name>
  --context NAME            Override cluster.context from the config.
  --pod-cidr CIDR           Override cluster.networks.pod from the config.
  --field-manager NAME      Server-Side Apply manager. Default: mbox-deploy
  --force-conflicts         Take ownership of conflicting fields. Use only
                            after confirming Helm/other managers no longer own
                            these MagicBox resources.
  --restart-existing        Restart an existing mboxplatform-dispatcher and mboxgw after apply
                            so ConfigMap/Secret changes take effect.
  --skip-diff               Do not run kubectl diff.
  --skip-routes             Do not sync and list APISIX routes.
  --admin-local-port PORT   Local port used for APISIX Admin port-forward.
                            Default: 19180
  --rollout-timeout VALUE   kubectl rollout timeout. Default: 10m
  -h, --help                Show this help.

The script validates and renders the one config file, reconciles node role
labels, prepares and verifies shared storage, applies all Kubernetes resources,
waits for components, checks endpoints/etcd, and syncs APISIX routes by default.
Before validation, context and Pod CIDR use command-line values first, existing
non-REPLACE_ME config values second, and cluster auto-detection only as the
fallback. The configured service network is manual and is never overwritten.
EOF
}

CONFIG_FILE="${CONFIG_FILE:-${DEPLOY_DIR}/config/dev.yaml}"
OUTPUT_DIR="${OUTPUT_DIR:-}"
KUBE_CONTEXT="${KUBE_CONTEXT:-}"
POD_CIDR_ARG="${POD_CIDR_ARG:-}"
FIELD_MANAGER="${FIELD_MANAGER:-mbox-deploy}"
FORCE_CONFLICTS=false
RESTART_EXISTING=false
RUN_DIFF=true
SYNC_ROUTES=true
ADMIN_LOCAL_PORT=19180
ROLLOUT_TIMEOUT=10m

while (($#)); do
  case "$1" in
    --config)
      (($# >= 2)) || die "--config requires a value"
      CONFIG_FILE="$2"
      shift 2
      ;;
    --output-dir)
      (($# >= 2)) || die "--output-dir requires a value"
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --context)
      (($# >= 2)) || die "--context requires a value"
      KUBE_CONTEXT="$2"
      shift 2
      ;;
    --pod-cidr)
      (($# >= 2)) || die "--pod-cidr requires a value"
      POD_CIDR_ARG="$2"
      shift 2
      ;;
    --field-manager)
      (($# >= 2)) || die "--field-manager requires a value"
      FIELD_MANAGER="$2"
      shift 2
      ;;
    --force-conflicts)
      FORCE_CONFLICTS=true
      shift
      ;;
    --restart-existing)
      RESTART_EXISTING=true
      shift
      ;;
    --skip-diff)
      RUN_DIFF=false
      shift
      ;;
    --skip-routes)
      SYNC_ROUTES=false
      shift
      ;;
    --admin-local-port)
      (($# >= 2)) || die "--admin-local-port requires a value"
      ADMIN_LOCAL_PORT="$2"
      shift 2
      ;;
    --rollout-timeout)
      (($# >= 2)) || die "--rollout-timeout requires a value"
      ROLLOUT_TIMEOUT="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown option: $1"
      ;;
  esac
done

require_command kubectl
require_command "$PYTHON_BIN"

CONFIG_FILE="$(resolve_path "$CONFIG_FILE")"
if [[ -z "$OUTPUT_DIR" ]]; then
  config_name="$(basename "$CONFIG_FILE")"
  OUTPUT_DIR="${DEPLOY_DIR}/rendered/${config_name%.*}"
else
  OUTPUT_DIR="$(resolve_path "$OUTPUT_DIR")"
fi

cluster_config_args=(--config "$CONFIG_FILE")
if [[ -n "$KUBE_CONTEXT" ]]; then
  cluster_config_args+=(--context "$KUBE_CONTEXT")
fi
if [[ -n "$POD_CIDR_ARG" ]]; then
  cluster_config_args+=(--pod-cidr "$POD_CIDR_ARG")
fi
log "Resolve and update Kubernetes context and Pod CIDR"
bash "${DEPLOY_DIR}/scripts/fill-cluster-network.sh" \
  "${cluster_config_args[@]}"

load_deploy_config

remaining_replacements="$(
  "$PYTHON_BIN" - "$CONFIG_FILE" <<'PY'
import sys
from pathlib import Path
import yaml

value = yaml.safe_load(Path(sys.argv[1]).read_text(encoding="utf-8"))
paths = []

def walk(item, path=""):
    if isinstance(item, dict):
        for key, child in item.items():
            walk(child, f"{path}.{key}" if path else str(key))
    elif isinstance(item, list):
        for index, child in enumerate(item):
            walk(child, f"{path}[{index}]")
    elif isinstance(item, str) and "REPLACE_ME" in item:
        paths.append(path)

walk(value)
print(" ".join(paths))
PY
)"
if [[ -n "$remaining_replacements" ]]; then
  die "config still contains REPLACE_ME at: $remaining_replacements"
fi

[[ "$ADMIN_LOCAL_PORT" =~ ^[0-9]+$ ]] \
  || die "--admin-local-port must be an integer from 1024 to 65535"
admin_port_number=$((10#$ADMIN_LOCAL_PORT))
((admin_port_number >= 1024 && admin_port_number <= 65535)) \
  || die "--admin-local-port must be an integer from 1024 to 65535"
ADMIN_LOCAL_PORT="$admin_port_number"

apply_args=(apply --server-side "--field-manager=${FIELD_MANAGER}")
if [[ "$FORCE_CONFLICTS" == true ]]; then
  apply_args+=(--force-conflicts)
  echo "WARNING: --force-conflicts will take over conflicting MagicBox fields." >&2
fi

CRD_FILE="${OUTPUT_DIR}/crds.yaml"
RBAC_FILE="${OUTPUT_DIR}/rbac.yaml"
MANIFEST_FILE="${OUTPUT_DIR}/mbox.yaml"

log "Render and validate configuration"
bash "${DEPLOY_DIR}/render.sh" "$CONFIG_FILE" "$OUTPUT_DIR"
for rendered_file in "$CRD_FILE" "$RBAC_FILE" "$MANIFEST_FILE" \
  "${OUTPUT_DIR}/runtime-specs.json"; do
  test -f "$rendered_file" || die "rendered file not found: $rendered_file"
done

platform_required=$((CONTROLLER_REPLICAS > DISPATCHER_REPLICAS ? CONTROLLER_REPLICAS : DISPATCHER_REPLICAS))
gateway_required=$((GATEWAY_REPLICAS > GATEWAY_ETCD_REPLICAS ? GATEWAY_REPLICAS : GATEWAY_ETCD_REPLICAS))
platform_reschedulable_required=$((platform_required + 1))
gateway_reschedulable_required=$((gateway_required + 1))

((${#PLATFORM_NODES[@]} >= platform_required)) \
  || die "cluster.nodes.platform needs at least $platform_required nodes for the configured replicas"
((${#GATEWAY_NODES[@]} >= gateway_required)) \
  || die "cluster.nodes.gateway needs at least $gateway_required nodes for the configured replicas"
if [[ "$REQUIRE_NODE_FAILOVER" == "true" ]]; then
  ((${#WORKER_NODES[@]} >= 2)) \
    || die "cluster.nodes.worker needs at least 2 nodes when ha.require_node_failover is true"
fi

log "Target confirmation"
echo "Config:          $CONFIG_FILE"
echo "Rendered output: $OUTPUT_DIR"
echo "Context:         $KUBE_CONTEXT"
echo "Namespaces:      $PLATFORM_NAMESPACE, $WORKER_NAMESPACE, $GATEWAY_NAMESPACE, $UI_NAMESPACE"
echo "Platform nodes:  ${PLATFORM_NODES[*]}"
echo "Gateway nodes:   ${GATEWAY_NODES[*]}"
echo "Worker nodes:    ${WORKER_NODES[*]}"
echo "Platform label:  ${PLATFORM_LABEL}=true"
echo "Gateway label:   ${GATEWAY_LABEL}=true"
echo "Worker label:    ${WORKER_LABEL}=true"
echo "Replicas:        controller=$CONTROLLER_REPLICAS dispatcher=$DISPATCHER_REPLICAS gateway=$GATEWAY_REPLICAS etcd=$GATEWAY_ETCD_REPLICAS ui=$UI_REPLICAS workers=$WORKER_MIN_REPLICAS..$WORKER_MAX_REPLICAS_DISPLAY"
echo "Service access:  gateway=$GATEWAY_SERVICE_TYPE http-node-port=$GATEWAY_HTTP_NODE_PORT tls-node-port=$GATEWAY_TLS_NODE_PORT ui=$UI_SERVICE_TYPE"
if [[ "$REQUIRE_NODE_FAILOVER" != "true" ]]; then
  echo "Availability:    Node failover is disabled for this environment." >&2
elif ((${#PLATFORM_NODES[@]} < platform_reschedulable_required)); then
  echo "Availability:    Platform has no spare node; service may run with reduced replicas after a node failure." >&2
else
  echo "Availability:    Platform can restore all configured replicas after one node failure."
fi
if [[ "$REQUIRE_NODE_FAILOVER" != "true" ]]; then
  :
elif ((${#GATEWAY_NODES[@]} < gateway_reschedulable_required)); then
  echo "Availability:    Gateway has no spare node; service may run with reduced replicas after a node failure." >&2
else
  echo "Availability:    Gateway can restore all configured replicas after one node failure."
fi
if ((GATEWAY_ETCD_REPLICAS == 1)); then
  echo "Availability:    Gateway etcd is single-member and may be temporarily unavailable while rescheduling." >&2
fi
kube cluster-info >/dev/null
kube get nodes -o wide

existing_etcd_replicas="$(
  kube -n "$GATEWAY_NAMESPACE" get statefulset mboxgw-etcd \
    -o jsonpath='{.spec.replicas}' 2>/dev/null || true
)"
if [[ -n "$existing_etcd_replicas" &&
  "$existing_etcd_replicas" != "$GATEWAY_ETCD_REPLICAS" ]]; then
  die "existing Gateway etcd has $existing_etcd_replicas member(s), but this config resolves to $GATEWAY_ETCD_REPLICAS; changing etcd membership in place is unsafe, so fully uninstall with shared Gateway etcd data removal before reinstalling"
fi

declare -A configured_nodes=()
for configured_node in \
  "${PLATFORM_NODES[@]}" \
  "${GATEWAY_NODES[@]}" \
  "${WORKER_NODES[@]}"
do
  [[ "$configured_node" =~ ^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$ ]] \
    || die "invalid Kubernetes node name in config: $configured_node"
  configured_nodes["$configured_node"]=true
done

for configured_node in "${!configured_nodes[@]}"; do
  node_ready="$(
    kube get node "$configured_node" \
      -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' \
      2>/dev/null
  )" || die "configured node does not exist: $configured_node"
  [[ "$node_ready" == "True" ]] \
    || die "configured node is not Ready: $configured_node"
done

reconcile_role_label() {
  local label="$1"
  shift
  local node
  local -A desired=()

  for node in "$@"; do
    desired["$node"]=true
  done

  while IFS= read -r node; do
    [[ -n "$node" ]] || continue
    if [[ -z "${desired[$node]:-}" ]]; then
      kube label node "$node" "${label}-"
    fi
  done < <(
    kube get nodes -l "$label" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
  )

  for node in "$@"; do
    kube label node "$node" "${label}=true" --overwrite
  done
}

log "Reconcile MagicBox role labels from config"
reconcile_role_label "$PLATFORM_LABEL" "${PLATFORM_NODES[@]}"
reconcile_role_label "$GATEWAY_LABEL" "${GATEWAY_NODES[@]}"
reconcile_role_label "$WORKER_LABEL" "${WORKER_NODES[@]}"

ready_node_count_for_label() {
  local label="$1"

  kube get nodes -l "${label}=true" -o json \
    | "$PYTHON_BIN" -c '
import json
import sys

nodes = json.load(sys.stdin).get("items", [])
print(sum(
    1
    for node in nodes
    if any(
        condition.get("type") == "Ready"
        and condition.get("status") == "True"
        for condition in node.get("status", {}).get("conditions", [])
    )
))
'
}

platform_ready="$(ready_node_count_for_label "$PLATFORM_LABEL")"
gateway_ready="$(ready_node_count_for_label "$GATEWAY_LABEL")"
worker_ready="$(ready_node_count_for_label "$WORKER_LABEL")"

((platform_ready >= platform_required)) \
  || die "need at least $platform_required Ready nodes labelled ${PLATFORM_LABEL}=true for the configured replicas; found $platform_ready"
((gateway_ready >= gateway_required)) \
  || die "need at least $gateway_required Ready nodes labelled ${GATEWAY_LABEL}=true for the configured replicas; found $gateway_ready"
if [[ "$REQUIRE_NODE_FAILOVER" == "true" ]]; then
  ((worker_ready >= 2)) \
    || die "need at least 2 Ready nodes labelled ${WORKER_LABEL}=true for worker failover; found $worker_ready"
else
  ((worker_ready >= 1)) \
    || die "need at least 1 Ready node labelled ${WORKER_LABEL}=true; found $worker_ready"
fi

echo "Ready role nodes: platform=$platform_ready gateway=$gateway_ready worker=$worker_ready"
kube get nodes -l "${PLATFORM_LABEL}=true" -o wide
kube get nodes -l "${GATEWAY_LABEL}=true" -o wide
kube get nodes -l "${WORKER_LABEL}=true" -o wide

kube get crd networkpolicies.crd.projectcalico.org >/dev/null 2>&1 \
  || die "Calico NetworkPolicy CRD is absent; complete the prerequisite section in deploy/README.md first"

kubeadm_cluster_configuration="$(
  kube -n kube-system get configmap kubeadm-config \
    -o jsonpath='{.data.ClusterConfiguration}' 2>/dev/null || true
)"
detected_service_cidr=""
if [[ -n "$kubeadm_cluster_configuration" ]]; then
  detected_service_cidr="$(
    "$PYTHON_BIN" -c '
import sys
import yaml

value = yaml.safe_load(sys.stdin.read()) or {}
print((value.get("networking") or {}).get("serviceSubnet", ""))
' <<<"$kubeadm_cluster_configuration"
  )"
fi
if [[ -n "$detected_service_cidr" ]]; then
  echo "Worker allowed service networks: ${ALLOWED_SERVICE_CIDRS[*]}"
  echo "Kubernetes Service CIDR (diagnostic only): $detected_service_cidr"
else
  echo "WARNING: kubeadm Service CIDR was unavailable; Worker allowed service networks are ${ALLOWED_SERVICE_CIDRS[*]}." >&2
fi

enabled_pod_cidrs="$(
  kube get ippools.crd.projectcalico.org -o json \
    | "$PYTHON_BIN" -c '
import json
import sys

value = json.load(sys.stdin)
for item in value.get("items", []):
    spec = item.get("spec", {})
    if not spec.get("disabled", False) and spec.get("cidr"):
        print(spec["cidr"])
'
)"
[[ -n "$enabled_pod_cidrs" ]] \
  || die "Calico has no enabled IPPool CIDR"
mapfile -t detected_pod_cidrs <<<"$enabled_pod_cidrs"
pod_cidr_detected=false
for detected_pod_cidr in "${detected_pod_cidrs[@]}"; do
  if [[ "$POD_CIDR" == "$detected_pod_cidr" ]]; then
    pod_cidr_detected=true
    break
  fi
done
if [[ "$pod_cidr_detected" == true ]]; then
  echo "Pod CIDR verified from Calico: $POD_CIDR"
else
  echo "WARNING: cluster.networks.pod is $POD_CIDR, while enabled Calico IPPool CIDRs are: ${detected_pod_cidrs[*]}; continuing with the configured value." >&2
fi

log "Create namespaces"
for namespace in \
  "$PLATFORM_NAMESPACE" \
  "$WORKER_NAMESPACE" \
  "$GATEWAY_NAMESPACE" \
  "$UI_NAMESPACE"
do
  kube create namespace "$namespace" --dry-run=client -o yaml \
    | kube "${apply_args[@]}" -f -
done

prepare_shared_storage() {
  local marker_name=".mbox-deploy-dev-storage-check"
  local marker_mount="/mnt/mbox-shared/${marker_name}"
  local marker_token="mbox-$("$PYTHON_BIN" -c 'import secrets; print(secrets.token_hex(12))')"
  local path relative_path node job_name job_command
  local etcd_relative_path="" etcd_topology_marker=""
  local -a storage_paths=("$UI_HOST_PATH")
  local -a storage_nodes=("${PLATFORM_NODES[@]}")
  local -a unique_nodes=()
  local -A seen_nodes=()

  [[ "$SHARED_ROOT" =~ ^/[A-Za-z0-9._/-]+$ && "$SHARED_ROOT" != "/" ]] \
    || die "storage.shared_root contains unsupported characters or is unsafe: $SHARED_ROOT"

  if [[ "$REDIS_ENABLED" == true && -z "$REDIS_STORAGE_CLASS" ]]; then
    storage_paths+=("$REDIS_HOST_PATH")
  fi
  if [[ -z "$GATEWAY_ETCD_STORAGE_CLASS" ]]; then
    etcd_relative_path="${GATEWAY_ETCD_HOST_PATH#"${SHARED_ROOT}/"}"
    [[ "$etcd_relative_path" != "$GATEWAY_ETCD_HOST_PATH" &&
      -n "$etcd_relative_path" ]] \
      || die "gateway_etcd.host_path must be below storage.shared_root"
    etcd_topology_marker="/mnt/mbox-shared/${etcd_relative_path}/.mbox-member-count"
    for ((member = 0; member < GATEWAY_ETCD_REPLICAS; member++)); do
      storage_paths+=("${GATEWAY_ETCD_HOST_PATH}/member-${member}")
    done
    storage_nodes+=("${GATEWAY_NODES[@]}")
  fi

  for node in "${storage_nodes[@]}"; do
    if [[ -z "${seen_nodes[$node]:-}" ]]; then
      seen_nodes["$node"]=true
      unique_nodes+=("$node")
    fi
  done

  job_command="set -eu"
  for path in "${storage_paths[@]}"; do
    [[ "$path" =~ ^/[A-Za-z0-9._/-]+$ ]] \
      || die "shared storage path contains unsupported characters: $path"
    relative_path="${path#"${SHARED_ROOT}/"}"
    [[ "$relative_path" != "$path" && -n "$relative_path" ]] \
      || die "shared storage path must be below storage.shared_root: $path"
    job_command+="; mkdir -p '/mnt/mbox-shared/${relative_path}'"
  done
  if [[ -n "$etcd_topology_marker" ]]; then
    job_command+="; if [ -f '${etcd_topology_marker}' ]; then"
    job_command+=" test \"\$(cat '${etcd_topology_marker}')\" = '${GATEWAY_ETCD_REPLICAS}'"
    job_command+=" || { echo 'Gateway etcd member count differs from preserved data; delete old shared etcd data before changing topology' >&2; exit 1; };"
    job_command+=" elif find '/mnt/mbox-shared/${etcd_relative_path}' -mindepth 2 -print -quit | grep -q .; then"
    job_command+=" echo 'Unmarked Gateway etcd data already exists; clean or migrate it before installation' >&2; exit 1;"
    job_command+=" else printf '%s' '${GATEWAY_ETCD_REPLICAS}' > '${etcd_topology_marker}'; fi"
  fi
  job_command+="; printf '%s' '${marker_token}' > '${marker_mount}'"

  run_storage_job() {
    local name="$1"
    local target_node="$2"
    local command_text="$3"

    kube -n "$PLATFORM_NAMESPACE" delete job "$name" \
      --ignore-not-found --wait=true >/dev/null
    kube -n "$PLATFORM_NAMESPACE" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${name}
  labels:
    app.kubernetes.io/name: mbox-storage-preflight
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app.kubernetes.io/name: mbox-storage-preflight
    spec:
      nodeName: ${target_node}
      restartPolicy: Never
      containers:
        - name: check
          image: ${BUSYBOX_IMAGE}
          imagePullPolicy: IfNotPresent
          command: ["/bin/sh", "-ec"]
          args:
            - >-
              ${command_text}
          volumeMounts:
            - name: shared
              mountPath: /mnt/mbox-shared
      volumes:
        - name: shared
          hostPath:
            path: ${SHARED_ROOT}
            type: Directory
EOF
    if ! kube -n "$PLATFORM_NAMESPACE" wait \
      --for=condition=complete "job/${name}" --timeout=5m; then
      kube -n "$PLATFORM_NAMESPACE" logs "job/${name}" >&2 || true
      kube -n "$PLATFORM_NAMESPACE" describe "job/${name}" >&2 || true
      kube -n "$PLATFORM_NAMESPACE" delete jobs \
        -l app.kubernetes.io/name=mbox-storage-preflight \
        --ignore-not-found --wait=false >/dev/null || true
      die "shared storage preflight failed on node: $target_node"
    fi
  }

  log "Prepare and verify shared storage on every configured storage node"
  kube -n "$PLATFORM_NAMESPACE" delete jobs \
    -l app.kubernetes.io/name=mbox-storage-preflight \
    --ignore-not-found --wait=true >/dev/null
  run_storage_job "mbox-storage-prepare" "${unique_nodes[0]}" "$job_command"

  for index in "${!unique_nodes[@]}"; do
    node="${unique_nodes[$index]}"
    job_name="mbox-storage-verify-${index}"
    job_command="set -eu; test \"\$(cat '${marker_mount}')\" = '${marker_token}'"
    for path in "${storage_paths[@]}"; do
      relative_path="${path#"${SHARED_ROOT}/"}"
      job_command+="; test -d '/mnt/mbox-shared/${relative_path}'"
    done
    run_storage_job "$job_name" "$node" "$job_command"
  done

  run_storage_job \
    "mbox-storage-cleanup" \
    "${unique_nodes[0]}" \
    "set -eu; rm -f '${marker_mount}'"
  kube -n "$PLATFORM_NAMESPACE" delete jobs \
    -l app.kubernetes.io/name=mbox-storage-preflight \
    --ignore-not-found --wait=true >/dev/null
  echo "Shared storage verified across nodes: ${unique_nodes[*]}"
  echo "Prepared paths: ${storage_paths[*]}"
}

"$PYTHON_BIN" "$SCRIPT_DIR/../security/internal/etcd_cluster.py" preflight \
  --manifest "$MANIFEST_FILE" --context "$KUBE_CONTEXT"
prepare_shared_storage

log "Apply MagicBox CRDs"
kube "${apply_args[@]}" -f "$CRD_FILE"
for crd in \
  agents.platform.mbox.local \
  agentrevisions.platform.mbox.local \
  agentruntimes.platform.mbox.local \
  workerpools.platform.mbox.local
do
  kube wait --for=condition=Established "crd/$crd" --timeout=120s
done

log "Apply Controller RBAC"
kube "${apply_args[@]}" -f "$RBAC_FILE"

had_dispatcher=false
had_gateway=false
kube -n "$PLATFORM_NAMESPACE" get deployment/mboxplatform-dispatcher \
  >/dev/null 2>&1 && had_dispatcher=true
kube -n "$GATEWAY_NAMESPACE" get deployment/mboxgw \
  >/dev/null 2>&1 && had_gateway=true

log "Server-side validation"
dry_run_args=("${apply_args[@]}" --dry-run=server -f "$MANIFEST_FILE")
kube "${dry_run_args[@]}"

if [[ "$RUN_DIFF" == true ]]; then
  log "Manifest diff"
  diff_args=(diff --server-side "--field-manager=${FIELD_MANAGER}" -f "$MANIFEST_FILE")
  if [[ "$FORCE_CONFLICTS" == true ]]; then
    diff_args+=(--force-conflicts)
  fi
  set +e
  kube "${diff_args[@]}"
  diff_status=$?
  set -e
  ((diff_status <= 1)) || die "kubectl diff failed with exit code $diff_status"
fi

log "Apply main manifest"
kube "${apply_args[@]}" -f "$MANIFEST_FILE"

if [[ "$RESTART_EXISTING" == true ]]; then
  log "Restart existing ConfigMap/Secret consumers"
  if [[ "$had_dispatcher" == true ]]; then
    kube -n "$PLATFORM_NAMESPACE" rollout restart deployment/mboxplatform-dispatcher
  fi
  if [[ "$had_gateway" == true ]]; then
    kube -n "$GATEWAY_NAMESPACE" rollout restart deployment/mboxgw
  fi
fi

log "Wait for workloads"
if [[ "$REDIS_ENABLED" == true ]]; then
  kube -n "$PLATFORM_NAMESPACE" rollout status \
    statefulset/mbox-redis "--timeout=${ROLLOUT_TIMEOUT}"
fi
"$PYTHON_BIN" "$SCRIPT_DIR/../security/internal/etcd_workload.py" \
  --context "$KUBE_CONTEXT" --namespace "$GATEWAY_NAMESPACE" \
  --name mboxgw-etcd --timeout "$ROLLOUT_TIMEOUT"
"$PYTHON_BIN" "$SCRIPT_DIR/../security/internal/etcd_cluster.py" bootstrap \
  --manifest "$MANIFEST_FILE" --context "$KUBE_CONTEXT"
for target in \
  "${PLATFORM_NAMESPACE}:mboxplatform-controller-manager" \
  "${PLATFORM_NAMESPACE}:mboxplatform-dispatcher" \
  "${GATEWAY_NAMESPACE}:mboxgw" \
  "${UI_NAMESPACE}:mboxmonitor"
do
  namespace="${target%%:*}"
  deployment="${target#*:}"
  kube -n "$namespace" rollout status \
    "deployment/${deployment}" "--timeout=${ROLLOUT_TIMEOUT}"
done

log "Verify WorkerPool and service endpoints"
kube wait --for=condition=Available workerpool/wp-agent-runtime \
  "--timeout=${ROLLOUT_TIMEOUT}"
kube get workerpool wp-agent-runtime -o wide
kube -n "$WORKER_NAMESPACE" get pod -o wide
wait_for_endpoints "$PLATFORM_NAMESPACE" mboxplatform-dispatcher \
  || die "mboxplatform-dispatcher endpoint did not become ready"
wait_for_endpoints "$PLATFORM_NAMESPACE" mboxplatform-lifecycle \
  || die "mboxplatform-lifecycle endpoint did not become ready"
if [[ "$REDIS_ENABLED" == true ]]; then
  wait_for_endpoints "$PLATFORM_NAMESPACE" mbox-redis \
    || die "mbox-redis endpoint did not become ready"
fi
wait_for_endpoints "$GATEWAY_NAMESPACE" mboxgw-gateway \
  || die "mboxgw-gateway endpoint did not become ready"
wait_for_endpoints "$UI_NAMESPACE" mboxmonitor \
  || die "mboxmonitor endpoint did not become ready"

log "Verify the ${GATEWAY_ETCD_REPLICAS}-member Gateway etcd cluster"
if "$PYTHON_BIN" - "$MANIFEST_FILE" <<'PY'
import sys, yaml
docs = yaml.safe_load_all(open(sys.argv[1], encoding='utf-8'))
sys.exit(0 if any(d and d.get('kind') == 'ConfigMap' and
    'security.yaml' in d.get('data', {}) for d in docs) else 1)
PY
then
  # bootstrap already authenticated root and validated the APISIX boundary;
  # etcd 3.6 rejects anonymous Maintenance/Status, so do not run the old probe.
  "$PYTHON_BIN" "$SCRIPT_DIR/../security/internal/etcd_cluster.py" bootstrap \
    --manifest "$MANIFEST_FILE" --context "$KUBE_CONTEXT"
else
  kube -n "$GATEWAY_NAMESPACE" exec mboxgw-etcd-0 -- \
    /usr/local/bin/etcdctl --endpoints=http://mboxgw-etcd:2379 \
    endpoint status --cluster -w table
fi

PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
cleanup_port_forward() {
  if [[ -n "$PORT_FORWARD_PID" ]]; then
    kill "$PORT_FORWARD_PID" >/dev/null 2>&1 || true
    wait "$PORT_FORWARD_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$PORT_FORWARD_LOG" ]]; then
    rm -f "$PORT_FORWARD_LOG"
  fi
}
trap cleanup_port_forward EXIT

if [[ "$SYNC_ROUTES" == true ]]; then
  require_command curl
  require_command base64
  for route_file in \
    "${DEPLOY_DIR}/scripts/sync-routes.sh" \
    "${DEPLOY_DIR}/scripts/list-routes.sh" \
    "${DEPLOY_DIR}/scripts/render-route.py" \
    "${DEPLOY_DIR}/routes/agent-business.json" \
    "${DEPLOY_DIR}/routes/traffic-policy.json" \
    "${DEPLOY_DIR}/routes/opentelemetry.json"
  do
    test -f "$route_file" || die "route deployment file not found: $route_file"
  done

  log "Sync APISIX routes"
  PORT_FORWARD_LOG="$(mktemp)"
  kube -n "$GATEWAY_NAMESPACE" port-forward \
    service/mboxgw-admin "${ADMIN_LOCAL_PORT}:9180" \
    >"$PORT_FORWARD_LOG" 2>&1 &
  PORT_FORWARD_PID=$!

  admin_url="http://127.0.0.1:${ADMIN_LOCAL_PORT}"
  admin_ready=false
  for _ in {1..30}; do
    if ! kill -0 "$PORT_FORWARD_PID" >/dev/null 2>&1; then
      sed -n '1,120p' "$PORT_FORWARD_LOG" >&2
      die "APISIX Admin port-forward exited"
    fi
    if curl --silent --output /dev/null --max-time 1 \
      "${admin_url}/apisix/admin/routes"; then
      admin_ready=true
      break
    fi
    sleep 1
  done
  [[ "$admin_ready" == true ]] || {
    sed -n '1,120p' "$PORT_FORWARD_LOG" >&2
    die "APISIX Admin port-forward did not become ready"
  }

  APISIX_ADMIN_KEY="$(
    kube -n "$GATEWAY_NAMESPACE" get secret mboxgw-admin-credentials \
      -o jsonpath='{.data.admin}' | base64 --decode
  )"
  [[ -n "$APISIX_ADMIN_KEY" ]] || die "APISIX admin key is empty"
  export APISIX_ADMIN_KEY
  export APISIX_ADMIN_URL="$admin_url"
  export DISPATCHER_UPSTREAM="mboxplatform-dispatcher.$PLATFORM_NAMESPACE.svc.cluster.local:19080"
  bash "${DEPLOY_DIR}/scripts/sync-routes.sh"
  bash "${DEPLOY_DIR}/scripts/list-routes.sh"

  dispatcher_service_ports="$(
    kube -n "$PLATFORM_NAMESPACE" get service mboxplatform-dispatcher \
      -o jsonpath='{range .spec.ports[*]}{.port}{" "}{end}'
  )"
  case " ${dispatcher_service_ports} " in
    *" 80 "*)
      log "Remove legacy mboxplatform-dispatcher Service port 80 after APISIX switched to 19080"
      kube -n "$PLATFORM_NAMESPACE" patch service mboxplatform-dispatcher \
        --type=merge \
        --patch '{"spec":{"ports":[{"name":"dispatcher-http","port":19080,"protocol":"TCP","targetPort":"http"}]}}'
      ;;
  esac
  unset APISIX_ADMIN_KEY
fi

log "Installation completed"
kube -n "$PLATFORM_NAMESPACE" get deployment,statefulset,pod,service,pdb -o wide
kube -n "$GATEWAY_NAMESPACE" get deployment,statefulset,pod,service,endpoints,pdb -o wide
kube -n "$UI_NAMESPACE" get deployment,pod,service,endpoints -o wide
kube get workerpool,agent,agentrevision,agentruntime
