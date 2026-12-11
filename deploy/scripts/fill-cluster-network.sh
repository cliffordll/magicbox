#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"
CONFIG_FILE="${DEPLOY_DIR}/config/dev.yaml"
KUBE_CONTEXT=""
POD_CIDR_ARG=""

die() {
  echo "ERROR: $*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage:
  bash scripts/fill-cluster-network.sh [options]

Options:
  --config PATH    Config YAML to update.
                   Default: deploy/config/dev.yaml
  --context NAME  Override cluster.context.
  --pod-cidr CIDR Override cluster.networks.pod.
  -h, --help      Show this help.

The script updates only:
  cluster.context
  cluster.networks.pod

cluster.networks.allowed_service_cidrs must be set manually and is never
changed by this script. For context and Pod CIDR, the priority is command-line
value, existing non-REPLACE_ME config value, then automatic detection. The
real Kubernetes Service CIDR is read from kube-system/kubeadm-config for
diagnostics only.
No confirmation prompt is shown.
EOF
}

while (($#)); do
  case "$1" in
    --config)
      (($# >= 2)) || die "--config requires a value"
      CONFIG_FILE="$2"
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
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown option: $1"
      ;;
  esac
done

command -v kubectl >/dev/null 2>&1 || die "required command not found: kubectl"
command -v "$PYTHON_BIN" >/dev/null 2>&1 \
  || die "required command not found: $PYTHON_BIN"

CONFIG_FILE="$(
  "$PYTHON_BIN" - "$CONFIG_FILE" <<'PY'
import sys
import json
from pathlib import Path

path = Path(sys.argv[1])
if not path.is_absolute():
    path = Path.cwd() / path
print(path.resolve())
PY
)"
[[ -f "$CONFIG_FILE" ]] || die "config file not found: $CONFIG_FILE"

readarray -t configured_values < <(
  "$PYTHON_BIN" - "$CONFIG_FILE" <<'PY'
import json
import sys
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit(
        "ERROR: PyYAML is required: python3 -m pip install PyYAML"
    ) from exc

value = yaml.safe_load(Path(sys.argv[1]).read_text(encoding="utf-8")) or {}
cluster = value.get("cluster") or {}
networks = cluster.get("networks") or {}
print(cluster.get("context", ""))
print(json.dumps(networks.get("allowed_service_cidrs", []), separators=(",", ":")))
print(networks.get("pod", ""))
PY
)
CONFIG_CONTEXT="${configured_values[0]:-}"
ALLOWED_SERVICE_CIDRS_JSON="${configured_values[1]:-[]}"
CONFIG_POD_CIDR="${configured_values[2]:-}"

if [[ -n "$KUBE_CONTEXT" ]]; then
  CONTEXT_SOURCE="command line"
elif [[ -n "$CONFIG_CONTEXT" && "$CONFIG_CONTEXT" != "REPLACE_ME" ]]; then
  KUBE_CONTEXT="$CONFIG_CONTEXT"
  CONTEXT_SOURCE="config"
else
  KUBE_CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
  CONTEXT_SOURCE="auto-detected current context"
fi
[[ -n "$KUBE_CONTEXT" ]] || die "Kubernetes context is empty"

kubectl --context "$KUBE_CONTEXT" cluster-info >/dev/null \
  || die "cannot access Kubernetes context: $KUBE_CONTEXT"

kubeadm_cluster_configuration="$(
  kubectl --context "$KUBE_CONTEXT" \
    -n kube-system get configmap kubeadm-config \
    -o jsonpath='{.data.ClusterConfiguration}' 2>/dev/null || true
)"
[[ -n "$kubeadm_cluster_configuration" ]] \
  || die "kube-system/kubeadm-config does not contain ClusterConfiguration"

readarray -t kubeadm_networks < <(
  "$PYTHON_BIN" -c '
import sys
import yaml

value = yaml.safe_load(sys.stdin.read()) or {}
networking = value.get("networking") or {}
print(networking.get("serviceSubnet", ""))
print(networking.get("podSubnet", ""))
' <<<"$kubeadm_cluster_configuration"
)
KUBERNETES_SERVICE_CIDR="${kubeadm_networks[0]:-}"
KUBEADM_POD_CIDR="${kubeadm_networks[1]:-}"
[[ -n "$KUBERNETES_SERVICE_CIDR" ]] \
  || die "kubeadm ClusterConfiguration does not define networking.serviceSubnet"

if [[ -n "$POD_CIDR_ARG" ]]; then
  POD_CIDR="$POD_CIDR_ARG"
  POD_CIDR_SOURCE="command line"
elif [[ -n "$CONFIG_POD_CIDR" && "$CONFIG_POD_CIDR" != "REPLACE_ME" ]]; then
  POD_CIDR="$CONFIG_POD_CIDR"
  POD_CIDR_SOURCE="config"
else
  enabled_pod_cidrs="$(
    kubectl --context "$KUBE_CONTEXT" \
      get ippools.crd.projectcalico.org -o json \
      | "$PYTHON_BIN" -c '
import json
import sys

value = json.load(sys.stdin)
for item in value.get("items", []):
    spec = item.get("spec", {})
    if not spec.get("disabled", False) and spec.get("cidr"):
        print(spec["cidr"])
'
  )" || die "failed to read enabled Calico IPPools"
  [[ -n "$enabled_pod_cidrs" ]] || die "Calico has no enabled IPPool CIDR"
  mapfile -t detected_pod_cidrs <<<"$enabled_pod_cidrs"

  if ((${#detected_pod_cidrs[@]} == 1)); then
    POD_CIDR="${detected_pod_cidrs[0]}"
  elif [[ -n "$KUBEADM_POD_CIDR" ]]; then
    POD_CIDR=""
    for detected_cidr in "${detected_pod_cidrs[@]}"; do
      if [[ "$detected_cidr" == "$KUBEADM_POD_CIDR" ]]; then
        POD_CIDR="$detected_cidr"
        break
      fi
    done
    [[ -n "$POD_CIDR" ]] || die \
      "multiple enabled Calico IPPools found (${detected_pod_cidrs[*]}), and none matches kubeadm podSubnet $KUBEADM_POD_CIDR"
  else
    die "multiple enabled Calico IPPools found (${detected_pod_cidrs[*]}); use one unambiguous cluster Pod CIDR"
  fi
  POD_CIDR_SOURCE="auto-detected Calico IPPool"
fi

"$PYTHON_BIN" - "$CONFIG_FILE" "$KUBE_CONTEXT" "$ALLOWED_SERVICE_CIDRS_JSON" "$POD_CIDR" <<'PY'
import ipaddress
import json
import os
import re
import sys
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit(
        "ERROR: PyYAML is required: python3 -m pip install PyYAML"
    ) from exc

path = Path(sys.argv[1])
context, allowed_service_cidrs_json, pod_cidr = sys.argv[2:]

allowed_service_cidrs = json.loads(allowed_service_cidrs_json)
if (
    not isinstance(allowed_service_cidrs, list)
    or not allowed_service_cidrs
    or any(not isinstance(value, str) or not value for value in allowed_service_cidrs)
):
    raise SystemExit(
        "ERROR: cluster.networks.allowed_service_cidrs must be a non-empty CIDR string list"
    )
if len(allowed_service_cidrs) != len(set(allowed_service_cidrs)):
    raise SystemExit(
        "ERROR: cluster.networks.allowed_service_cidrs contains duplicates"
    )
service_networks = [
    ipaddress.ip_network(value, strict=True) for value in allowed_service_cidrs
]
pod_network = ipaddress.ip_network(pod_cidr, strict=True)
for service_network in service_networks:
    if service_network.overlaps(pod_network):
        raise SystemExit(
            f"ERROR: allowed service CIDR {service_network} overlaps Pod CIDR {pod_cidr}"
        )

raw = path.read_bytes()
newline = "\r\n" if b"\r\n" in raw else "\n"
text = raw.decode("utf-8")
lines = text.splitlines()

cluster_start = next(
    (index for index, line in enumerate(lines) if line == "cluster:"),
    None,
)
if cluster_start is None:
    raise SystemExit("ERROR: config.cluster mapping was not found")

cluster_end = len(lines)
for index in range(cluster_start + 1, len(lines)):
    line = lines[index]
    if line and not line.startswith((" ", "\t", "#")):
        cluster_end = index
        break

context_index = next(
    (
        index
        for index in range(cluster_start + 1, cluster_end)
        if re.match(r"^  context\s*:", lines[index])
    ),
    None,
)
networks_start = next(
    (
        index
        for index in range(cluster_start + 1, cluster_end)
        if re.match(r"^  networks\s*:", lines[index])
    ),
    None,
)
if context_index is None or networks_start is None:
    raise SystemExit(
        "ERROR: config.cluster.context or config.cluster.networks was not found"
    )

networks_end = cluster_end
for index in range(networks_start + 1, cluster_end):
    line = lines[index]
    if line.strip() and not line.lstrip().startswith("#"):
        indent = len(line) - len(line.lstrip(" "))
        if indent <= 2:
            networks_end = index
            break

pod_index = next(
    (
        index
        for index in range(networks_start + 1, networks_end)
        if re.match(r"^    pod\s*:", lines[index])
    ),
    None,
)
if pod_index is None:
    raise SystemExit(
        "ERROR: config.cluster.networks.pod was not found"
    )

escaped_context = context.replace("\\", "\\\\").replace('"', '\\"')
lines[context_index] = f'  context: "{escaped_context}"'
lines[pod_index] = f"    pod: {pod_cidr}"

updated = newline.join(lines) + newline
parsed = yaml.safe_load(updated)
if parsed["cluster"]["context"] != context:
    raise SystemExit("ERROR: failed to update cluster.context")
if parsed["cluster"]["networks"] != {
    "allowed_service_cidrs": allowed_service_cidrs,
    "pod": pod_cidr,
}:
    raise SystemExit("ERROR: failed to update cluster.networks")

temporary = path.with_suffix(path.suffix + ".tmp")
temporary.write_bytes(updated.encode("utf-8"))
os.chmod(temporary, path.stat().st_mode)
temporary.replace(path)
PY

echo "Updated: $CONFIG_FILE"
echo "cluster.context:          $KUBE_CONTEXT ($CONTEXT_SOURCE)"
echo "cluster.networks.allowed_service_cidrs: $ALLOWED_SERVICE_CIDRS_JSON (manual; unchanged)"
echo "Kubernetes Service CIDR:  $KUBERNETES_SERVICE_CIDR (diagnostic only)"
echo "cluster.networks.pod:     $POD_CIDR ($POD_CIDR_SOURCE)"
