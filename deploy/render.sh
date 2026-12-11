#!/usr/bin/env bash

set -Eeuo pipefail
umask 077

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_PATH="${1:-$SCRIPT_DIR/config/dev.yaml}"
config_name="$(basename -- "$CONFIG_PATH")"
OUTPUT_DIR="${2:-$SCRIPT_DIR/rendered/${config_name%.*}}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [[ ! -f "$CONFIG_PATH" ]]; then
  if [[ -f "${CONFIG_PATH}.example" ]]; then
    echo "ERROR: deployment config not found: $CONFIG_PATH" >&2
    echo "Create it first: cp ${CONFIG_PATH}.example $CONFIG_PATH" >&2
  else
    echo "ERROR: deployment config not found: $CONFIG_PATH" >&2
  fi
  exit 1
fi

command -v "$PYTHON_BIN" >/dev/null 2>&1 || {
  echo "ERROR: Python 3 is required: $PYTHON_BIN" >&2
  exit 1
}

"$PYTHON_BIN" - "$CONFIG_PATH" "$SCRIPT_DIR/templates" "$OUTPUT_DIR" <<'PY'
from __future__ import annotations

import copy
import ipaddress
import json
import re
import sys
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit("ERROR: PyYAML is required: python3 -m pip install PyYAML") from exc


config_path = Path(sys.argv[1]).resolve()
template_root = Path(sys.argv[2]).resolve()
output_dir = Path(sys.argv[3]).resolve()
placeholder = re.compile(
    r"\[\[\s*config\.([A-Za-z_][A-Za-z0-9_.-]*)(?:\s*\|\s*(raw|json))?\s*\]\]"
)
legacy_placeholder = re.compile(
    r"\{\{\s*config\.([A-Za-z_][A-Za-z0-9_.-]*)(?:\s*\|\s*(raw|json))?\s*\}\}"
)


def lookup(values: dict, path: str):
    current = values
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            raise KeyError(path)
        current = current[part]
    return current


def substitute(text: str, values: dict, *, allow_objects: bool = False) -> str:
    def replace(match: re.Match[str]) -> str:
        key, output_filter = match.groups()
        try:
            value = lookup(values, key)
        except KeyError as exc:
            raise ValueError(f"missing config value: {key}") from exc
        if output_filter == "json":
            return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        if isinstance(value, (dict, list)) and not allow_objects:
            raise ValueError(f"config value requires '| json': {key}")
        if value is None:
            return ""
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)

    return placeholder.sub(replace, text)


def resolve_config(raw: dict) -> dict:
    resolved = copy.deepcopy(raw)
    for _ in range(20):
        changed = False
        current_values = resolved

        def walk(value, values=current_values):
            nonlocal changed
            if isinstance(value, dict):
                return {key: walk(item) for key, item in value.items()}
            if isinstance(value, list):
                return [walk(item) for item in value]
            if isinstance(value, str):
                updated = substitute(value, values)
                changed = changed or updated != value
                return updated
            return value

        resolved = walk(resolved)
        if not changed:
            break
    else:
        raise ValueError("config references did not stabilize after 20 passes")

    unresolved = []
    legacy = []

    def find(value, path=""):
        if isinstance(value, dict):
            for key, item in value.items():
                find(item, f"{path}.{key}" if path else key)
        elif isinstance(value, list):
            for index, item in enumerate(value):
                find(item, f"{path}[{index}]")
        elif isinstance(value, str):
            if placeholder.search(value):
                unresolved.append(path)
            if legacy_placeholder.search(value):
                legacy.append(path)

    find(resolved)
    if legacy:
        raise ValueError(
            "legacy double-brace config references found at: "
            + ", ".join(legacy)
            + "; use [[ config.path ]]"
        )
    if unresolved:
        raise ValueError("unresolved config references: " + ", ".join(unresolved))
    return resolved


def normalize_node_groups(config: dict) -> dict:
    node_groups = config.get("cluster", {}).get("nodes", {})
    if not isinstance(node_groups, dict):
        raise ValueError("config.cluster.nodes must be a mapping")

    for role in ("platform", "gateway", "worker"):
        nodes = node_groups.get(role)
        if isinstance(nodes, str):
            try:
                nodes = yaml.safe_load(nodes)
            except yaml.YAMLError as exc:
                raise ValueError(
                    f"config.cluster.nodes.{role} contains an invalid YAML list"
                ) from exc
            node_groups[role] = nodes
        if (
            not isinstance(nodes, list)
            or not nodes
            or any(
                not isinstance(node, str) or not node.strip()
                for node in nodes
            )
        ):
            raise ValueError(
                f"config.cluster.nodes.{role} must be a non-empty string list "
                "or a quoted YAML list such as \"[node1, node2]\""
            )
        if len(nodes) != len(set(nodes)):
            raise ValueError(f"config.cluster.nodes.{role} contains duplicates")
    return node_groups


def render(relative_path: str, values: dict) -> str:
    path = template_root / relative_path
    source = path.read_text(encoding="utf-8")
    legacy = sorted({match.group(1) for match in legacy_placeholder.finditer(source)})
    if legacy:
        raise ValueError(
            f"legacy double-brace config references in {relative_path}: "
            + ", ".join(legacy)
            + "; use [[ config.path ]]"
        )
    rendered = substitute(source, values)
    remaining = sorted({match.group(1) for match in placeholder.finditer(rendered)})
    if remaining:
        raise ValueError(
            f"unresolved placeholders in {relative_path}: {', '.join(remaining)}"
        )
    return rendered.strip()


if not config_path.is_file():
    raise SystemExit(f"ERROR: config file not found: {config_path}")
if not template_root.is_dir():
    raise SystemExit(f"ERROR: template directory not found: {template_root}")

raw_config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
if not isinstance(raw_config, dict):
    raise SystemExit("ERROR: config root must be a YAML mapping")

try:
    config = resolve_config(raw_config)

    worker_defaults = {
        "capacity": {
            "max_runtimes_per_pod": 32,
            "max_streams_per_pod": 20,
        },
        "scale_up": {
            # Preserve the pre-feature behavior when an older environment
            # config does not declare proactive scaling.
            "threshold_percent": 100,
            "placement_target_percent": 100,
        },
        "scale_down": {
            "min_idle_pods": 0,
            "idle_ttl_seconds": 120,
        },
        "pod": {
            "termination_grace_period_seconds": 120,
            "workspace_size": "20Gi",
        },
        "manager": {
            "workspace": "/var/lib/mboxmgr",
            "runtime_spec_revision": "20260723-redis-service-dns",
            "agent_start_timeout_seconds": 180,
            "max_concurrent_starts": 4,
            "fault_injection_enabled": True,
            "resources": {
                "cpu_request": "4000m",
                "cpu_limit": "4000m",
                "memory_request": "32Gi",
                "memory_limit": "32Gi",
            },
        },
        "nginx": {
            "idam_upstream": "http://127.0.0.1:32101",
            "resources": {
                "cpu_request": "25m",
                "cpu_limit": "1000m",
                "memory_request": "32Mi",
                "memory_limit": "128Mi",
            },
        },
    }

    def apply_defaults(target: dict, defaults: dict, path: str) -> None:
        for key, default_value in defaults.items():
            item_path = f"{path}.{key}" if path else key
            if key not in target:
                target[key] = copy.deepcopy(default_value)
                continue
            if isinstance(default_value, dict):
                if not isinstance(target[key], dict):
                    raise ValueError(f"config.{item_path} must be a mapping")
                apply_defaults(target[key], default_value, item_path)

    worker_config = config.setdefault("worker", {})
    if not isinstance(worker_config, dict):
        raise ValueError("config.worker must be a mapping")
    apply_defaults(worker_config, worker_defaults, "worker")

    upload_config = config.setdefault("upload", {})
    if not isinstance(upload_config, dict):
        raise ValueError("config.upload must be a mapping")
    apply_defaults(upload_config, {"max_request_body_mib": 3072}, "upload")
    max_request_body_mib = upload_config["max_request_body_mib"]
    if (
        not isinstance(max_request_body_mib, int)
        or isinstance(max_request_body_mib, bool)
        or max_request_body_mib < 1
    ):
        raise ValueError(
            "config.upload.max_request_body_mib must be a positive integer"
        )
    upload_config["max_request_body_bytes"] = max_request_body_mib * 1024 * 1024
    upload_config["nginx_client_max_body_size"] = f"{max_request_body_mib}m"

    capacity_config = worker_config["capacity"]
    for field in ("max_runtimes_per_pod", "max_streams_per_pod"):
        value = capacity_config[field]
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"config.worker.capacity.{field} must be a positive integer")
    scale_up_config = worker_config["scale_up"]
    for field in ("threshold_percent", "placement_target_percent"):
        value = scale_up_config[field]
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value < 1
            or value > 100
        ):
            raise ValueError(f"config.worker.scale_up.{field} must be an integer from 1 to 100")
    replacement_paths = []

    def find_replacements(value, path=""):
        if isinstance(value, dict):
            for key, item in value.items():
                find_replacements(item, f"{path}.{key}" if path else str(key))
        elif isinstance(value, list):
            for index, item in enumerate(value):
                find_replacements(item, f"{path}[{index}]")
        elif isinstance(value, str) and "REPLACE_ME" in value:
            replacement_paths.append(path)

    find_replacements(config)
    if replacement_paths:
        raise ValueError(
            "config still contains REPLACE_ME at: "
            + ", ".join(replacement_paths)
        )
    node_groups = normalize_node_groups(config)
    crd_paths = sorted((template_root / "platform" / "crds").glob("*.yaml"))
    if len(crd_paths) != 4:
        raise ValueError(
            f"expected 4 MagicBox CRD templates, found {len(crd_paths)}"
        )
    crds_yaml = "\n---\n".join(
        render(path.relative_to(template_root).as_posix(), config)
        for path in crd_paths
    ) + "\n"
    crd_documents = [item for item in yaml.safe_load_all(crds_yaml) if item]
    if len(crd_documents) != 4 or any(
        item.get("kind") != "CustomResourceDefinition"
        for item in crd_documents
    ):
        raise ValueError("generated crds.yaml must contain exactly 4 CRDs")

    rbac_yaml = render("platform/rbac.yaml", config) + "\n"
    rbac_documents = [item for item in yaml.safe_load_all(rbac_yaml) if item]
    expected_rbac = {
        ("ClusterRole", "mboxplatform-manager-role"),
        ("Role", "mboxplatform-leader-election-role"),
    }
    actual_rbac = {
        (item.get("kind"), item.get("metadata", {}).get("name"))
        for item in rbac_documents
    }
    if actual_rbac != expected_rbac:
        raise ValueError("generated rbac.yaml contains unexpected resources")

    runtime_json = render("worker/runtime-specs.json", config)
    runtime_specs = json.loads(runtime_json)
    specs = runtime_specs.get("specs") if isinstance(runtime_specs, dict) else None
    if not isinstance(specs, dict) or not specs:
        raise ValueError("config.runtime_specs.specs must be a non-empty mapping")
    for spec_name, spec in specs.items():
        command = spec.get("command") if isinstance(spec, dict) else None
        if (not isinstance(command, list) or not command
                or not all(isinstance(part, str) and part for part in command)):
            raise ValueError(f"config.runtime_specs.specs.{spec_name}.command must be a non-empty list")

    json.loads(runtime_json)
    runtime_config_map = "\n".join(
        [
            "apiVersion: v1",
            "kind: ConfigMap",
            "metadata:",
            "  name: mboxmgr-runtime-specs",
            f"  namespace: {config['cluster']['namespaces']['worker']}",
            "data:",
            "  runtime-specs.json: |",
            *[f"    {line}" for line in runtime_json.splitlines()],
        ]
    )
    redis_config = config.get("redis", {})
    if not isinstance(redis_config, dict):
        raise ValueError("config.redis must be a mapping")
    redis_enabled = redis_config.get("enabled", False)
    if not isinstance(redis_enabled, bool):
        raise ValueError("config.redis.enabled must be true or false")

    manifest_parts = [render("namespaces.yaml", config)]
    if redis_enabled:
        redis_storage_class = redis_config.get("storage_class")
        if not isinstance(redis_storage_class, str):
            raise ValueError("config.redis.storage_class must be a string")
        if redis_storage_class == "":
            redis_host_path = redis_config.get("host_path")
            if not isinstance(redis_host_path, str) or not redis_host_path.startswith("/"):
                raise ValueError(
                    "config.redis.host_path must be an absolute path when storage_class is empty"
                )
        redis_manifest = render("platform/redis.yaml", config)
        if redis_storage_class != "":
            redis_documents = redis_manifest.split("\n---\n")
            redis_manifest = "\n---\n".join(
                document
                for document in redis_documents
                if yaml.safe_load(document).get("kind") != "PersistentVolume"
            )
        manifest_parts.append(redis_manifest)

    node_labels = config.get("cluster", {}).get("node_labels", {})
    if not isinstance(node_labels, dict):
        raise ValueError("config.cluster.node_labels must be a mapping")
    for role in ("platform", "gateway", "worker"):
        label = node_labels.get(role)
        if not isinstance(label, str) or not label:
            raise ValueError(f"config.cluster.node_labels.{role} must be a non-empty string")

    network_config = config.get("cluster", {}).get("networks", {})
    if not isinstance(network_config, dict):
        raise ValueError("config.cluster.networks must be a mapping")
    allowed_service_cidrs = network_config.get("allowed_service_cidrs")
    if (
        not isinstance(allowed_service_cidrs, list)
        or not allowed_service_cidrs
        or any(
            not isinstance(value, str) or not value
            for value in allowed_service_cidrs
        )
    ):
        raise ValueError(
            "config.cluster.networks.allowed_service_cidrs must be a "
            "non-empty CIDR string list"
        )
    if len(allowed_service_cidrs) != len(set(allowed_service_cidrs)):
        raise ValueError(
            "config.cluster.networks.allowed_service_cidrs contains duplicates"
        )
    parsed_allowed_service_cidrs = []
    for network_value in allowed_service_cidrs:
        try:
            parsed_allowed_service_cidrs.append(
                ipaddress.ip_network(network_value, strict=True)
            )
        except ValueError as exc:
            raise ValueError(
                "config.cluster.networks.allowed_service_cidrs contains an "
                "invalid "
                f"network CIDR: {network_value}"
            ) from exc

    pod_cidr = network_config.get("pod")
    if not isinstance(pod_cidr, str) or not pod_cidr:
        raise ValueError("config.cluster.networks.pod must be a CIDR string")
    try:
        parsed_pod_cidr = ipaddress.ip_network(pod_cidr, strict=True)
    except ValueError as exc:
        raise ValueError(
            "config.cluster.networks.pod is not a valid network CIDR: "
            f"{pod_cidr}"
        ) from exc
    for parsed_service_cidr in parsed_allowed_service_cidrs:
        if parsed_service_cidr.overlaps(parsed_pod_cidr):
            raise ValueError(
                "config.cluster.networks.allowed_service_cidrs entry "
                f"{parsed_service_cidr} overlaps config.cluster.networks.pod "
                f"{parsed_pod_cidr}"
            )

    ha_config = config.get("ha", {})
    if not isinstance(ha_config, dict):
        raise ValueError("config.ha must be a mapping")
    replica_fields = (
        "controller_replicas",
        "dispatcher_replicas",
        "gateway_replicas",
        "ui_replicas",
        "worker_min_replicas",
    )
    for field in replica_fields:
        value = ha_config.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"config.ha.{field} must be a positive integer")
    require_node_failover = ha_config.get("require_node_failover")
    if not isinstance(require_node_failover, bool):
        raise ValueError("config.ha.require_node_failover must be true or false")
    configured_worker_max_replicas = ha_config.get("worker_max_replicas")
    if configured_worker_max_replicas == "unlimited":
        worker_max_replicas = 10000
    elif (
        isinstance(configured_worker_max_replicas, int)
        and not isinstance(configured_worker_max_replicas, bool)
        and 1 <= configured_worker_max_replicas <= 10000
    ):
        worker_max_replicas = configured_worker_max_replicas
    else:
        raise ValueError(
            "config.ha.worker_max_replicas must be unlimited or an integer "
            "from 1 to 10000"
        )
    configured_etcd_replicas = ha_config.get("gateway_etcd_replicas")
    if configured_etcd_replicas == "auto":
        gateway_node_count = len(node_groups["gateway"])
        gateway_etcd_replicas = 1 if gateway_node_count < 3 else 3
    elif (
        isinstance(configured_etcd_replicas, int)
        and not isinstance(configured_etcd_replicas, bool)
        and configured_etcd_replicas in (1, 3)
    ):
        gateway_etcd_replicas = configured_etcd_replicas
    else:
        raise ValueError(
            "config.ha.gateway_etcd_replicas must be auto, 1, or 3"
        )
    if gateway_etcd_replicas > len(node_groups["gateway"]):
        raise ValueError(
            "config.ha.gateway_etcd_replicas resolves to "
            f"{gateway_etcd_replicas}, but cluster.nodes.gateway has only "
            f"{len(node_groups['gateway'])} node(s)"
        )
    ha_config["gateway_etcd_replicas"] = gateway_etcd_replicas
    config["computed"] = {
        "gateway_etcd_initial_cluster": ",".join(
            f"mboxgw-etcd-{index}=http://mboxgw-etcd-{index}."
            "mboxgw-etcd-headless.$(POD_NAMESPACE).svc.cluster.local:2380"
            for index in range(gateway_etcd_replicas)
        ),
        "gateway_etcd_quorum": gateway_etcd_replicas // 2 + 1,
        "worker_max_replicas": worker_max_replicas,
        "allowed_service_cidrs_yaml": "\n".join(
            f"          - {cidr}" for cidr in allowed_service_cidrs
        ),
    }
    if ha_config["ui_replicas"] != 1:
        raise ValueError("config.ha.ui_replicas must be 1 because MagicBoxUI uses SQLite")
    if ha_config["worker_min_replicas"] > worker_max_replicas:
        raise ValueError(
            "config.ha.worker_min_replicas cannot exceed worker_max_replicas"
        )

    rollout_revisions = config.get("rollout_revisions", {})
    if not isinstance(rollout_revisions, dict):
        raise ValueError("config.rollout_revisions must be a mapping")
    for component in (
        "controller",
        "dispatcher",
        "gateway",
        "ui",
        "worker_pod",
    ):
        rollout_revision = rollout_revisions.get(component)
        if (
            not isinstance(rollout_revision, str)
            or not rollout_revision
            or len(rollout_revision) > 128
            or re.fullmatch(r"[A-Za-z0-9._-]+", rollout_revision) is None
        ):
            raise ValueError(
                f"config.rollout_revisions.{component} must be a non-empty "
                "string of at most 128 letters, digits, dots, underscores, "
                "or hyphens"
            )

    access_config = config.get("access", {})
    if not isinstance(access_config, dict):
        raise ValueError("config.access must be a mapping")
    for field in ("gateway_service_type", "ui_service_type"):
        value = access_config.get(field)
        if value not in ("ClusterIP", "NodePort", "LoadBalancer"):
            raise ValueError(
                f"config.access.{field} must be ClusterIP, NodePort, "
                "or LoadBalancer"
            )
    if access_config.get("ui_service_type") != "ClusterIP":
        raise ValueError("MagicBoxUI must use ClusterIP; access via authenticated port-forward only")
    gateway_node_port_entries = []
    configured_gateway_node_ports = []
    for field, name, service_port in (
        ("gateway_http_node_port", "apisix-gateway", 9080),
        ("gateway_tls_node_port", "apisix-gateway-tls", 9443),
    ):
        node_port = access_config.get(field, "disabled")
        if node_port == "disabled":
            continue
        if (
            not isinstance(node_port, int)
            or isinstance(node_port, bool)
            or not 1 <= node_port <= 65535
        ):
            raise ValueError(
                f"config.access.{field} must be disabled or an integer "
                "from 1 to 65535"
            )
        configured_gateway_node_ports.append(node_port)
        gateway_node_port_entries.extend(
            [
                f"    - name: {name}",
                f"      port: {service_port}",
                f"      targetPort: {service_port}",
                f"      nodePort: {node_port}",
                "      protocol: TCP",
            ]
        )
    gateway_node_port_enabled = bool(gateway_node_port_entries)
    if len(configured_gateway_node_ports) != len(
        set(configured_gateway_node_ports)
    ):
        raise ValueError(
            "config.access Gateway NodePort values must be unique"
        )
    if (
        gateway_node_port_enabled
        and access_config["gateway_service_type"] != "ClusterIP"
    ):
        raise ValueError(
            "config.access.gateway_service_type must be ClusterIP when "
            "Gateway NodePorts are enabled"
        )
    config["computed"]["gateway_node_port_entries_yaml"] = "\n".join(
        gateway_node_port_entries
    )

    ui_host_path = config.get("ui", {}).get("host_path")
    if not isinstance(ui_host_path, str) or not ui_host_path.startswith("/"):
        raise ValueError("config.ui.host_path must be an absolute shared path")

    shared_root = config.get("storage", {}).get("shared_root")
    if (
        not isinstance(shared_root, str)
        or not shared_root.startswith("/")
        or shared_root == "/"
    ):
        raise ValueError("config.storage.shared_root must be an absolute path other than /")
    shared_root_path = Path(shared_root)

    def require_below_shared_root(value: str, key: str) -> None:
        try:
            Path(value).relative_to(shared_root_path)
        except ValueError as exc:
            raise ValueError(f"config.{key} must be below storage.shared_root") from exc

    require_below_shared_root(ui_host_path, "ui.host_path")
    if redis_enabled and redis_config.get("storage_class") == "":
        require_below_shared_root(redis_config["host_path"], "redis.host_path")

    gateway_etcd = config.get("gateway_etcd", {})
    if not isinstance(gateway_etcd, dict):
        raise ValueError("config.gateway_etcd must be a mapping")
    gateway_etcd_storage_class = gateway_etcd.get("storage_class")
    if not isinstance(gateway_etcd_storage_class, str):
        raise ValueError("config.gateway_etcd.storage_class must be a string")
    if gateway_etcd_storage_class == "":
        gateway_etcd_host_path = gateway_etcd.get("host_path")
        if (
            not isinstance(gateway_etcd_host_path, str)
            or not gateway_etcd_host_path.startswith("/")
        ):
            raise ValueError(
                "config.gateway_etcd.host_path must be an absolute path "
                "when storage_class is empty"
            )
        require_below_shared_root(
            gateway_etcd_host_path, "gateway_etcd.host_path"
        )
    gateway_etcd_manifest = render("gateway/etcd.yaml", config)
    gateway_etcd_documents = gateway_etcd_manifest.split("\n---\n")
    selected_gateway_etcd_documents = []
    for document in gateway_etcd_documents:
        parsed_document = yaml.safe_load(document)
        if parsed_document.get("kind") == "PersistentVolume":
            if gateway_etcd_storage_class != "":
                continue
            member = int(
                parsed_document.get("metadata", {})
                .get("labels", {})
                .get("app.kubernetes.io/member", "-1")
            )
            if member >= gateway_etcd_replicas:
                continue
        selected_gateway_etcd_documents.append(document)
    gateway_etcd_manifest = "\n---\n".join(
        selected_gateway_etcd_documents
    )

    manifest_parts.extend([
        render("platform/controller.yaml", config),
        render("platform/dispatcher.yaml", config),
        runtime_config_map,
        render("worker/workerpool.yaml", config),
        render("worker/network-policy.yaml", config),
        gateway_etcd_manifest,
        render("gateway/apisix.yaml", config),
    ])
    if gateway_node_port_enabled:
        manifest_parts.append(render("gateway/nodeport.yaml", config))
    manifest_parts.append(render("ui/mboxmonitor.yaml", config))
    mbox_yaml = "\n---\n".join(manifest_parts) + "\n"
    sys.path.insert(0, str(template_root.parents[1] / 'security/internal'))
    from etcd_security import apply as apply_etcd_security
    mbox_yaml = apply_etcd_security(mbox_yaml, config.get('gateway_etcd', {}).get('security'))
    sys.path.insert(0, str(template_root.parent / 'scripts'))
    documents = [item for item in yaml.safe_load_all(mbox_yaml) if item]
    if not documents or any(not isinstance(item, dict) for item in documents):
        raise ValueError("generated mbox.yaml contains an invalid YAML document")
    pod_network_deployments = {
        "mboxplatform-controller-manager",
        "mboxplatform-dispatcher",
        "mboxgw",
        "mboxmonitor",
    }
    checked_deployments = set()
    for document in documents:
        if document.get("kind") != "Deployment":
            continue
        name = document.get("metadata", {}).get("name")
        if name not in pod_network_deployments:
            continue
        checked_deployments.add(name)
        pod_spec = document.get("spec", {}).get("template", {}).get("spec", {})
        if pod_spec.get("hostNetwork", False):
            raise ValueError(
                f"Deployment {name} must not enable hostNetwork"
            )
        for container in pod_spec.get("containers", []):
            for port in container.get("ports", []):
                if "hostPort" in port:
                    raise ValueError(
                        f"Deployment {name} must not define hostPort"
                    )
    if checked_deployments != pod_network_deployments:
        missing = ", ".join(sorted(pod_network_deployments - checked_deployments))
        raise ValueError(
            f"generated mbox.yaml is missing pod-network Deployment(s): {missing}"
        )
except (KeyError, TypeError, ValueError, yaml.YAMLError, json.JSONDecodeError) as exc:
    raise SystemExit(f"ERROR: render failed: {exc}") from exc

output_dir.mkdir(parents=True, exist_ok=True)
obsolete_gateway_values = output_dir / "gateway-values.yaml"
if obsolete_gateway_values.exists():
    obsolete_gateway_values.unlink()
outputs = {
    "crds.yaml": crds_yaml,
    "rbac.yaml": rbac_yaml,
    "mbox.yaml": mbox_yaml,
    "runtime-specs.json": runtime_json + "\n",
}
for name, content in outputs.items():
    target = output_dir / name
    temporary = target.with_suffix(target.suffix + ".tmp")
    temporary.write_text(content, encoding="utf-8", newline="\n")
    temporary.replace(target)
    print(target)
PY
