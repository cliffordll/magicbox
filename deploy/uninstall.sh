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

LIFECYCLE_PORT_FORWARD_PID=""
LIFECYCLE_PORT_FORWARD_LOG=""
LIFECYCLE_HTTP_STATUS=""
LIFECYCLE_HTTP_BODY=""
LIFECYCLE_TOKEN=""
LIFECYCLE_BASE_URL=""

cleanup_lifecycle_client() {
  if [[ -n "$LIFECYCLE_PORT_FORWARD_PID" ]]; then
    kill "$LIFECYCLE_PORT_FORWARD_PID" 2>/dev/null || true
    wait "$LIFECYCLE_PORT_FORWARD_PID" 2>/dev/null || true
    LIFECYCLE_PORT_FORWARD_PID=""
  fi
  if [[ -n "$LIFECYCLE_PORT_FORWARD_LOG" ]]; then
    rm -f -- "$LIFECYCLE_PORT_FORWARD_LOG"
    LIFECYCLE_PORT_FORWARD_LOG=""
  fi
}

lifecycle_http_request() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local response

  if ! response="$(
    MBOX_UNINSTALL_LIFECYCLE_TOKEN="$LIFECYCLE_TOKEN" \
    MBOX_UNINSTALL_LIFECYCLE_BODY="$body" \
      "$PYTHON_BIN" - "$method" "${LIFECYCLE_BASE_URL}${path}" <<'PY'
import os
import sys
import urllib.error
import urllib.request

method, url = sys.argv[1:3]
body = os.environ.get("MBOX_UNINSTALL_LIFECYCLE_BODY", "")
request = urllib.request.Request(
    url,
    data=body.encode("utf-8") if body else None,
    method=method,
    headers={
        "Authorization": "Bearer " + os.environ["MBOX_UNINSTALL_LIFECYCLE_TOKEN"],
        "Content-Type": "application/json",
        "Idempotency-Key": "mbox-environment-uninstall",
        "X-Mbox-Actor": "mbox-uninstall-script",
    },
)
try:
    with urllib.request.urlopen(request, timeout=15) as response:
        status = response.status
        payload = response.read().decode("utf-8", errors="replace")
except urllib.error.HTTPError as error:
    status = error.code
    payload = error.read().decode("utf-8", errors="replace")
except Exception as error:
    print(f"lifecycle request failed: {error}", file=sys.stderr)
    raise SystemExit(1)

print(status)
sys.stdout.write(payload)
PY
  )"; then
    return 1
  fi

  LIFECYCLE_HTTP_STATUS="${response%%$'\n'*}"
  if [[ "$response" == *$'\n'* ]]; then
    LIFECYCLE_HTTP_BODY="${response#*$'\n'}"
  else
    LIFECYCLE_HTTP_BODY=""
  fi
}

lifecycle_json_field() {
  local field="$1"

  MBOX_UNINSTALL_JSON="$LIFECYCLE_HTTP_BODY" \
    "$PYTHON_BIN" - "$field" <<'PY'
import json
import os
import sys

value = json.loads(os.environ["MBOX_UNINSTALL_JSON"])
for part in sys.argv[1].split("."):
    value = value.get(part) if isinstance(value, dict) else None
    if value is None:
        break
if value is not None:
    print(value, end="")
PY
}

lifecycle_timeout_seconds() {
  "$PYTHON_BIN" - "$DELETE_TIMEOUT" <<'PY'
import re
import sys

value = sys.argv[1].strip()
parts = re.findall(r"([0-9]+)([hms])", value)
if not parts or "".join(number + unit for number, unit in parts) != value:
    raise SystemExit(f"unsupported --delete-timeout value: {value}")
factors = {"h": 3600, "m": 60, "s": 1}
print(sum(int(number) * factors[unit] for number, unit in parts))
PY
}

start_lifecycle_client() {
  local first_agent="$1"
  local encoded_token

  encoded_token="$(
    kube -n "$PLATFORM_NAMESPACE" get secret mboxplatform-lifecycle-admin \
      -o jsonpath='{.data.token}' 2>/dev/null
  )" || {
    echo "Cannot read Secret mboxplatform-lifecycle-admin." >&2
    return 1
  }
  [[ -n "$encoded_token" ]] || {
    echo "Secret mboxplatform-lifecycle-admin has no token." >&2
    return 1
  }
  LIFECYCLE_TOKEN="$(
    MBOX_UNINSTALL_ENCODED_TOKEN="$encoded_token" \
      "$PYTHON_BIN" - <<'PY'
import base64
import os

print(base64.b64decode(os.environ["MBOX_UNINSTALL_ENCODED_TOKEN"]).decode("utf-8"), end="")
PY
  )" || return 1

  LIFECYCLE_PORT_FORWARD_LOG="$(mktemp)"
  kube -n "$PLATFORM_NAMESPACE" port-forward \
    service/mboxplatform-lifecycle "${LIFECYCLE_LOCAL_PORT}:80" \
    >"$LIFECYCLE_PORT_FORWARD_LOG" 2>&1 &
  LIFECYCLE_PORT_FORWARD_PID=$!
  LIFECYCLE_BASE_URL="http://127.0.0.1:${LIFECYCLE_LOCAL_PORT}"

  for _ in {1..30}; do
    if ! kill -0 "$LIFECYCLE_PORT_FORWARD_PID" 2>/dev/null; then
      echo "Lifecycle port-forward exited:" >&2
      cat "$LIFECYCLE_PORT_FORWARD_LOG" >&2 || true
      return 1
    fi
    if lifecycle_http_request GET "/v1/agents/${first_agent}" &&
      [[ "$LIFECYCLE_HTTP_STATUS" == 200 ]]; then
      return 0
    fi
    sleep 1
  done

  echo "Lifecycle Service did not become reachable through port-forward:" >&2
  cat "$LIFECYCLE_PORT_FORWARD_LOG" >&2 || true
  return 1
}

wait_lifecycle_operation() {
  local agent_id="$1"
  local operation_id="$2"
  local operation_kind="$3"
  local timeout_seconds deadline phase

  timeout_seconds="$(lifecycle_timeout_seconds)" || return 1
  deadline=$((SECONDS + timeout_seconds))
  while ((SECONDS < deadline)); do
    if ! lifecycle_http_request GET \
      "/v1/agents/${agent_id}/${operation_kind}/${operation_id}"; then
      sleep 2
      continue
    fi
    if [[ "$LIFECYCLE_HTTP_STATUS" != 200 ]]; then
      echo "Lifecycle status request returned HTTP ${LIFECYCLE_HTTP_STATUS}: ${LIFECYCLE_HTTP_BODY}" >&2
      return 1
    fi
    phase="$(lifecycle_json_field phase)" || return 1
    case "$phase" in
      Complete)
        return 0
        ;;
      Failed|PartialFailed|Superseded)
        echo "Lifecycle operation ${operation_id} ended in ${phase}: ${LIFECYCLE_HTTP_BODY}" >&2
        return 1
        ;;
    esac
    sleep 2
  done

  echo "Timed out waiting for lifecycle operation ${operation_id} (${operation_kind})." >&2
  return 1
}

delete_one_agent_via_lifecycle() {
  local agent_id="$1"
  local operation_id
  local offline_key="mbox-uninstall-offline-${agent_id}"
  local delete_key="mbox-uninstall-delete-${agent_id}"

  echo "Offlining Agent and deleting its Runtimes: $agent_id"
  lifecycle_http_request POST "/v1/agents/${agent_id}/offline" \
    "{\"mode\":\"force\",\"runtime_action\":\"delete\",\"reason\":\"MagicBox environment uninstall\",\"idempotency_key\":\"${offline_key}\"}" \
    || return 1
  if [[ "$LIFECYCLE_HTTP_STATUS" != 202 ]]; then
    echo "Offline request for ${agent_id} returned HTTP ${LIFECYCLE_HTTP_STATUS}: ${LIFECYCLE_HTTP_BODY}" >&2
    return 1
  fi
  operation_id="$(lifecycle_json_field operation_id)" || return 1
  [[ -n "$operation_id" ]] || {
    echo "Offline response for ${agent_id} has no operation_id: ${LIFECYCLE_HTTP_BODY}" >&2
    return 1
  }
  wait_lifecycle_operation "$agent_id" "$operation_id" operations || return 1

  echo "Permanently deleting Agent, Revisions, Runtimes, and routes: $agent_id"
  lifecycle_http_request DELETE "/v1/agents/${agent_id}" \
    "{\"confirm_agent_id\":\"${agent_id}\",\"release_routes\":true,\"reason\":\"MagicBox environment uninstall\",\"idempotency_key\":\"${delete_key}\"}" \
    || return 1
  if [[ "$LIFECYCLE_HTTP_STATUS" == 204 ]]; then
    return 0
  fi
  if [[ "$LIFECYCLE_HTTP_STATUS" != 202 ]]; then
    echo "Delete request for ${agent_id} returned HTTP ${LIFECYCLE_HTTP_STATUS}: ${LIFECYCLE_HTTP_BODY}" >&2
    return 1
  fi
  operation_id="$(lifecycle_json_field operation_id)" || return 1
  [[ -n "$operation_id" ]] || {
    echo "Delete response for ${agent_id} has no operation_id: ${LIFECYCLE_HTTP_BODY}" >&2
    return 1
  }
  wait_lifecycle_operation "$agent_id" "$operation_id" deletions
}

delete_agents_via_lifecycle() {
  local agent_resource="agents.platform.mbox.local"
  local agent_id
  local agent_output
  local -a agent_ids=()

  api_resource_exists "$agent_resource" || return 0
  agent_output="$(
    kube get "$agent_resource" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
  )" || {
    echo "Cannot list Agents before lifecycle cleanup." >&2
    return 1
  }
  if [[ -n "$agent_output" ]]; then
    mapfile -t agent_ids <<<"$agent_output"
  fi
  ((${#agent_ids[@]} > 0)) || return 0

  start_lifecycle_client "${agent_ids[0]}" || return 1
  for agent_id in "${agent_ids[@]}"; do
    [[ -n "$agent_id" ]] || continue
    delete_one_agent_via_lifecycle "$agent_id" || return 1
  done
}

force_remove_agents_before_dependents() {
  local agent_resource="agents.platform.mbox.local"
  local remaining

  api_resource_exists "$agent_resource" || return 0
  kube delete "$agent_resource" --all --wait=false \
    "--timeout=${DELETE_TIMEOUT}" || true
  patch_remaining_finalizers "$agent_resource"
  for _ in {1..60}; do
    remaining="$(kube get "$agent_resource" -o name 2>/dev/null || true)"
    [[ -z "$remaining" ]] && return 0
    sleep 1
  done
  echo "Agents still remain after emergency finalizer removal: $remaining" >&2
  return 1
}

usage() {
  cat <<'EOF'
Usage:
  bash deploy/uninstall.sh [options]

Options:
  --config PATH             The same environment config used for installation.
                            Default: deploy/config/dev.yaml
  --output-dir PATH         The same rendered manifest directory used for
                            installation. Default: deploy/rendered/<config-name>
  --context NAME            Override cluster.context from the config.
  --field-manager NAME      Kept for consistency. Default: mbox-deploy
  --force-finalizers        Last resort: remove finalizers only after normal CR
                            deletion fails. This can leave runtime/registry data.
  --delete-shared-data      Also empty configured static Redis, gateway etcd,
                            and MagicBoxUI shared paths through a Kubernetes Job.
                            This is irreversible.
  --delete-rendered         Delete the selected deploy/rendered directory.
  --yes                     Skip the interactive cluster-wide deletion prompt.
  --delete-timeout VALUE    Timeout for each delete/wait. Default: 10m
  --lifecycle-local-port N  Local port used to reach the lifecycle Service.
                            Default: 19082
  -h, --help                Show this help.

The script first uses the lifecycle Service to offline and permanently delete
Agents, then removes orphan CRs while the Controller is still running. It then
deletes the main manifest/namespaces, retained PVs, RBAC, CRDs, and MagicBox role
labels. Shared data is preserved unless --delete-shared-data is set.
EOF
}

CONFIG_FILE="${CONFIG_FILE:-${DEPLOY_DIR}/config/dev.yaml}"
OUTPUT_DIR="${OUTPUT_DIR:-}"
KUBE_CONTEXT="${KUBE_CONTEXT:-}"
FIELD_MANAGER="${FIELD_MANAGER:-mbox-deploy}"
FORCE_FINALIZERS=false
DELETE_SHARED_DATA=false
DELETE_RENDERED=false
ASSUME_YES=false
DELETE_TIMEOUT=10m
LIFECYCLE_LOCAL_PORT=19082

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
    --field-manager)
      (($# >= 2)) || die "--field-manager requires a value"
      FIELD_MANAGER="$2"
      shift 2
      ;;
    --force-finalizers)
      FORCE_FINALIZERS=true
      shift
      ;;
    --delete-shared-data)
      DELETE_SHARED_DATA=true
      shift
      ;;
    --delete-rendered)
      DELETE_RENDERED=true
      shift
      ;;
    --yes)
      ASSUME_YES=true
      shift
      ;;
    --delete-timeout)
      (($# >= 2)) || die "--delete-timeout requires a value"
      DELETE_TIMEOUT="$2"
      shift 2
      ;;
    --lifecycle-local-port)
      (($# >= 2)) || die "--lifecycle-local-port requires a value"
      LIFECYCLE_LOCAL_PORT="$2"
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
[[ "$LIFECYCLE_LOCAL_PORT" =~ ^[0-9]+$ ]] &&
  ((LIFECYCLE_LOCAL_PORT >= 1024 && LIFECYCLE_LOCAL_PORT <= 65535)) \
  || die "--lifecycle-local-port must be an integer from 1024 through 65535"
trap cleanup_lifecycle_client EXIT

CONFIG_FILE="$(resolve_path "$CONFIG_FILE")"
if [[ -z "$OUTPUT_DIR" ]]; then
  config_name="$(basename "$CONFIG_FILE")"
  OUTPUT_DIR="${DEPLOY_DIR}/rendered/${config_name%.*}"
else
  OUTPUT_DIR="$(resolve_path "$OUTPUT_DIR")"
fi

load_deploy_config

CRD_FILE="${OUTPUT_DIR}/crds.yaml"
RBAC_FILE="${OUTPUT_DIR}/rbac.yaml"
MANIFEST_FILE="${OUTPUT_DIR}/mbox.yaml"

if [[ "$DELETE_SHARED_DATA" == true ]]; then
  [[ "$SHARED_ROOT" == /* && "$SHARED_ROOT" != "/" && ${#SHARED_ROOT} -ge 5 ]] \
    || die "refusing unsafe storage.shared_root: $SHARED_ROOT"
  shared_data_paths=("$UI_HOST_PATH")
  if [[ "$REDIS_ENABLED" == true && -z "$REDIS_STORAGE_CLASS" ]]; then
    shared_data_paths+=("$REDIS_HOST_PATH")
  fi
  if [[ -z "$GATEWAY_ETCD_STORAGE_CLASS" ]]; then
    shared_data_paths+=("$GATEWAY_ETCD_HOST_PATH")
  fi
  for shared_path in "${shared_data_paths[@]}"; do
    [[ "$shared_path" == /* ]] || die "shared data path must be absolute: $shared_path"
    [[ "$shared_path" != "/" && ${#shared_path} -ge 16 ]] \
      || die "refusing unsafe shared data path: $shared_path"
    [[ "$shared_path" == "${SHARED_ROOT}/"* ]] \
      || die "shared data path must be below storage.shared_root: $shared_path"
  done
fi

if [[ "$DELETE_RENDERED" == true ]]; then
  case "${OUTPUT_DIR}/" in
    "${DEPLOY_DIR}/rendered/"?*/) ;;
    *) die "refusing to delete output outside deploy/rendered: $OUTPUT_DIR" ;;
  esac
fi

log "Target confirmation"
echo "Config:          $CONFIG_FILE"
echo "Rendered output: $OUTPUT_DIR"
echo "Context:         $KUBE_CONTEXT"
echo "Namespaces:      $PLATFORM_NAMESPACE, $WORKER_NAMESPACE, $GATEWAY_NAMESPACE, $UI_NAMESPACE"
kube cluster-info >/dev/null
kube get nodes -o wide

if [[ ! -f "$CRD_FILE" || ! -f "$RBAC_FILE" || ! -f "$MANIFEST_FILE" ]]; then
  log "Rendered files are missing; regenerate from the selected config"
  bash "${DEPLOY_DIR}/render.sh" "$CONFIG_FILE" "$OUTPUT_DIR"
fi

for rendered_file in "$CRD_FILE" "$RBAC_FILE" "$MANIFEST_FILE"; do
  test -f "$rendered_file" || die "rendered file not found: $rendered_file"
done

echo
echo "WARNING: This removes cluster-wide MagicBox CRs, CRDs, RBAC, four namespaces,"
echo "and all MagicBox workloads described by the selected environment."
kube get agent,agentrevision,agentruntime,workerpool 2>/dev/null || true
kube get \
  clusterrolebinding/mboxplatform-controller-manager \
  clusterrolebinding/mboxmonitor \
  --ignore-not-found

if [[ "$FORCE_FINALIZERS" == true ]]; then
  echo "WARNING: --force-finalizers can leave runtime or registry data." >&2
fi
if [[ "$DELETE_SHARED_DATA" == true ]]; then
  echo "WARNING: --delete-shared-data irreversibly empties:" >&2
  printf '  %s\n' "${shared_data_paths[@]}" >&2
fi

if [[ "$ASSUME_YES" != true ]]; then
  read -r -p "Type the target context '$KUBE_CONTEXT' to continue: " confirmation
  [[ "$confirmation" == "$KUBE_CONTEXT" ]] || die "confirmation did not match"
fi

api_resource_exists() {
  kube api-resources \
    --api-group=platform.mbox.local \
    -o name 2>/dev/null \
    | grep -Fxq "$1"
}

patch_remaining_finalizers() {
  local resource="$1"
  local object

  while IFS= read -r object; do
    [[ -n "$object" ]] || continue
    echo "Force-removing finalizers: $object" >&2
    kube patch "$object" --type=merge \
      -p '{"metadata":{"finalizers":[]}}'
  done < <(kube get "$resource" -o name 2>/dev/null || true)
}

delete_custom_resources() {
  local resource="$1"

  if ! api_resource_exists "$resource"; then
    echo "Skip absent API resource: $resource"
    return
  fi

  if kube delete "$resource" --all \
    --wait=true "--timeout=${DELETE_TIMEOUT}"; then
    return
  fi

  if [[ "$FORCE_FINALIZERS" != true ]]; then
    echo "Normal deletion failed. Controller and CRDs are intentionally kept." >&2
    kube get "$resource" \
      -o custom-columns='KIND:.kind,NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers' \
      >&2 || true
    kube -n "$PLATFORM_NAMESPACE" logs deployment/mboxplatform-controller-manager \
      --tail=300 >&2 || true
    die "fix the Controller/runtime cleanup problem, then rerun; use --force-finalizers only as a last resort"
  fi

  patch_remaining_finalizers "$resource"
  for _ in {1..60}; do
    remaining="$(kube get "$resource" -o name 2>/dev/null || true)"
    [[ -z "$remaining" ]] && return
    sleep 1
  done
  die "resources still remain after finalizer removal: $remaining"
}

log "Offline and permanently delete Agents through the lifecycle Service"
if ! delete_agents_via_lifecycle; then
  cleanup_lifecycle_client
  if [[ "$FORCE_FINALIZERS" != true ]]; then
    echo "Lifecycle cleanup failed. Controller, lifecycle Service, and CRDs are intentionally kept." >&2
    die "fix the lifecycle cleanup problem and rerun; use --force-finalizers only as a last resort"
  fi
  echo "WARNING: lifecycle cleanup failed; force-removing Agents before dependent CRs." >&2
  echo "WARNING: this emergency path can leave route, runtime, or registry data." >&2
  force_remove_agents_before_dependents \
    || die "failed to force-remove Agents before dependent CR cleanup"
fi
cleanup_lifecycle_client

log "Delete orphan MagicBox custom resources in dependency order"
delete_custom_resources agentruntimes.platform.mbox.local
delete_custom_resources agentrevisions.platform.mbox.local
delete_custom_resources agents.platform.mbox.local
delete_custom_resources workerpools.platform.mbox.local

redis_pv_name="$(
  kube -n "$PLATFORM_NAMESPACE" get pvc data-mbox-redis-0 \
    -o jsonpath='{.spec.volumeName}' 2>/dev/null || true
)"
echo "Redis PV before namespace deletion: ${redis_pv_name:-<none>}"

log "Delete lifecycle Service and main manifest"
kube -n "$PLATFORM_NAMESPACE" delete service mboxplatform-lifecycle \
  --ignore-not-found

set +e
kube delete -f "$MANIFEST_FILE" \
  --ignore-not-found \
  --wait=true \
  "--timeout=${DELETE_TIMEOUT}"
manifest_delete_status=$?
set -e
if ((manifest_delete_status != 0)); then
  echo "WARNING: manifest deletion returned $manifest_delete_status; checking namespaces." >&2
fi

for namespace in \
  "$PLATFORM_NAMESPACE" \
  "$WORKER_NAMESPACE" \
  "$GATEWAY_NAMESPACE" \
  "$UI_NAMESPACE"
do
  if resource_exists "namespace/$namespace"; then
    kube wait --for=delete "namespace/$namespace" \
      "--timeout=${DELETE_TIMEOUT}" \
      || {
        kube get "namespace/$namespace" -o yaml >&2 || true
        die "namespace deletion is stuck: $namespace"
      }
  fi
done

if [[ -n "$redis_pv_name" ]]; then
  kube delete "pv/$redis_pv_name" \
    --ignore-not-found \
    --wait=true \
    "--timeout=${DELETE_TIMEOUT}"
fi

log "Delete RBAC and CRDs"
kube delete -f "$RBAC_FILE" \
  --ignore-not-found \
  --wait=true \
  "--timeout=${DELETE_TIMEOUT}"
kube delete -f "$CRD_FILE" \
  --ignore-not-found \
  --wait=true \
  "--timeout=${DELETE_TIMEOUT}"

log "Remove MagicBox role labels"
for role_label in "$PLATFORM_LABEL" "$GATEWAY_LABEL" "$WORKER_LABEL"; do
  while IFS= read -r labelled_node; do
    [[ -n "$labelled_node" ]] || continue
    kube label node "$labelled_node" "${role_label}-"
  done < <(
    kube get nodes -l "$role_label" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
  )
done

if [[ "$DELETE_SHARED_DATA" == true ]]; then
  log "Delete files from shared storage through Kubernetes"
  cleanup_node=""
  declare -A cleanup_candidates=()
  for candidate_node in "${PLATFORM_NODES[@]}" "${GATEWAY_NODES[@]}"; do
    [[ -z "${cleanup_candidates[$candidate_node]:-}" ]] || continue
    cleanup_candidates["$candidate_node"]=true
    candidate_ready="$(
      kube get node "$candidate_node" \
        -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' \
        2>/dev/null || true
    )"
    if [[ "$candidate_ready" == "True" ]]; then
      cleanup_node="$candidate_node"
      break
    fi
  done
  [[ -n "$cleanup_node" ]] \
    || die "no configured Platform/Gateway node is Ready for shared-data cleanup"

  cleanup_command="set -eu"
  for shared_path in "${shared_data_paths[@]}"; do
    relative_path="${shared_path#"${SHARED_ROOT}/"}"
    cleanup_command+="; if [ -d '/mnt/mbox-shared/${relative_path}' ]; then find '/mnt/mbox-shared/${relative_path}' -mindepth 1 -depth -exec rm -rf {} \\; ; fi"
  done

  cleanup_namespace="mbox-storage-cleanup"
  kube create namespace "$cleanup_namespace" --dry-run=client -o yaml \
    | kube apply -f -
  kube -n "$cleanup_namespace" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: mbox-delete-shared-data
spec:
  backoffLimit: 0
  template:
    spec:
      nodeName: ${cleanup_node}
      restartPolicy: Never
      containers:
        - name: cleanup
          image: ${BUSYBOX_IMAGE}
          imagePullPolicy: IfNotPresent
          command: ["/bin/sh", "-ec"]
          args:
            - >-
              ${cleanup_command}
          volumeMounts:
            - name: shared
              mountPath: /mnt/mbox-shared
      volumes:
        - name: shared
          hostPath:
            path: ${SHARED_ROOT}
            type: Directory
EOF
  if ! kube -n "$cleanup_namespace" wait \
    --for=condition=complete job/mbox-delete-shared-data \
    "--timeout=${DELETE_TIMEOUT}"; then
    kube -n "$cleanup_namespace" logs job/mbox-delete-shared-data >&2 || true
    kube -n "$cleanup_namespace" describe job/mbox-delete-shared-data >&2 || true
    die "shared-data cleanup Job failed on node: $cleanup_node"
  fi
  kube delete namespace "$cleanup_namespace" \
    --wait=true "--timeout=${DELETE_TIMEOUT}"
  echo "Shared data removed through node: $cleanup_node"
fi

if [[ "$DELETE_RENDERED" == true ]]; then
  log "Delete rendered output"
  if [[ -d "$OUTPUT_DIR" ]]; then
    find "$OUTPUT_DIR" -mindepth 1 -depth -delete
    rmdir "$OUTPUT_DIR"
  fi
fi

log "Verify Kubernetes cleanup"
cleanup_failed=false
for resource in \
  "namespace/$PLATFORM_NAMESPACE" \
  "namespace/$WORKER_NAMESPACE" \
  "namespace/$GATEWAY_NAMESPACE" \
  "namespace/$UI_NAMESPACE" \
  crd/agents.platform.mbox.local \
  crd/agentrevisions.platform.mbox.local \
  crd/agentruntimes.platform.mbox.local \
  crd/workerpools.platform.mbox.local \
  clusterrole/mboxplatform-manager-role \
  clusterrole/mboxmonitor \
  clusterrolebinding/mboxplatform-controller-manager \
  clusterrolebinding/mboxmonitor
do
  if resource_exists "$resource"; then
    echo "Still exists: $resource" >&2
    cleanup_failed=true
  fi
done

for pv_name in \
  mbox-redis-pv \
  mboxgw-etcd-0 \
  mboxgw-etcd-1 \
  mboxgw-etcd-2 \
  "$redis_pv_name"
do
  [[ -n "$pv_name" ]] || continue
  if resource_exists "pv/$pv_name"; then
    echo "Still exists: pv/$pv_name" >&2
    cleanup_failed=true
  fi
done

if [[ "$cleanup_failed" == true ]]; then
  die "Kubernetes cleanup is incomplete"
fi

echo "Kubernetes MagicBox resources have been removed."
if [[ "$DELETE_SHARED_DATA" == true ]]; then
  echo "Configured static shared data was also removed."
else
  echo "Shared data was preserved. Use --delete-shared-data for an irreversible full reset."
fi
