import asyncio
import copy
import json
import math
import shlex
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from mboxmonitor.config import Settings
from mboxmonitor.models import (
    AgentRevisionTargetView,
    AgentRevisionView,
    AgentView,
    BusinessEndpointView,
    ClusterSnapshot,
    ComponentView,
    ManagerRuntimeSpecView,
    NodeView,
    RuntimeView,
    WorkerContainerView,
    WorkerPoolView,
    WorkerView,
)


class KubernetesMonitor:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._snapshot_lock = asyncio.Lock()
        self._cache: dict[str, tuple[float, ClusterSnapshot]] = {}
        self._mutation_lock = asyncio.Lock()

    async def update_worker_pool(
        self,
        name: str,
        min_replicas: int,
        max_replicas: int,
        max_runtimes_per_pod: int,
        max_streams_per_pod: int,
        max_concurrent_starts: int,
        manager_cpu_request_millicores: int,
        manager_cpu_limit_millicores: int,
        manager_memory_request_mebibytes: int,
        manager_memory_limit_mebibytes: int,
        nginx_cpu_request_millicores: int,
        nginx_cpu_limit_millicores: int,
        nginx_memory_request_mebibytes: int,
        nginx_memory_limit_mebibytes: int,
    ) -> None:
        async with self._mutation_lock:
            current = json.loads(await self._run("get", "workerpool", name, "-o", "json"))
            current_spec = current.get("spec", {})
            pod_template = copy.deepcopy(
                current_spec.get("podTemplate") or {"spec": {"containers": []}}
            )
            template_spec = pod_template.setdefault("spec", {})
            containers = template_spec.setdefault("containers", [])
            manager_container = next(
                (item for item in containers if item.get("name") == "manager"),
                None,
            )
            if manager_container is None:
                manager_container = {"name": "manager"}
                containers.append(manager_container)
            manager_environment = manager_container.setdefault("env", [])
            concurrent_starts = next(
                (
                    item
                    for item in manager_environment
                    if item.get("name") == "MBOX_MANAGER_MAX_CONCURRENT_STARTS"
                ),
                None,
            )
            concurrent_starts_value = {
                "name": "MBOX_MANAGER_MAX_CONCURRENT_STARTS",
                "value": str(max_concurrent_starts),
            }
            if concurrent_starts is None:
                manager_environment.append(concurrent_starts_value)
            else:
                concurrent_starts.clear()
                concurrent_starts.update(concurrent_starts_value)
            for container_name, cpu_request, cpu_limit, memory_request, memory_limit in (
                (
                    "manager",
                    manager_cpu_request_millicores,
                    manager_cpu_limit_millicores,
                    manager_memory_request_mebibytes,
                    manager_memory_limit_mebibytes,
                ),
                (
                    "nginx",
                    nginx_cpu_request_millicores,
                    nginx_cpu_limit_millicores,
                    nginx_memory_request_mebibytes,
                    nginx_memory_limit_mebibytes,
                ),
            ):
                container = next(
                    (item for item in containers if item.get("name") == container_name),
                    None,
                )
                if container is None:
                    container = {"name": container_name}
                    containers.append(container)
                resources = container.setdefault("resources", {})
                for resource_name, cpu_value, memory_value in (
                    ("requests", cpu_request, memory_request),
                    ("limits", cpu_limit, memory_limit),
                ):
                    quantities = resources.setdefault(resource_name, {})
                    if cpu_value:
                        quantities["cpu"] = f"{cpu_value}m"
                    else:
                        quantities.pop("cpu", None)
                    if memory_value:
                        quantities["memory"] = f"{memory_value}Mi"
                    else:
                        quantities.pop("memory", None)
            patch = {
                "metadata": {"resourceVersion": current.get("metadata", {}).get("resourceVersion")},
                "spec": {
                    "minReplicas": min_replicas,
                    "maxReplicas": max_replicas,
                    "capacity": {
                        "maxRuntimesPerPod": max_runtimes_per_pod,
                        "maxStreamsPerPod": max_streams_per_pod,
                    },
                    "podTemplate": pod_template,
                },
            }
            await self._run(
                "patch",
                "workerpool",
                name,
                "--type=merge",
                "-p",
                json.dumps(patch, separators=(",", ":")),
            )
            self._cache.clear()

    async def recreate_worker_pod(self, namespace: str, name: str, worker_pool: str) -> None:
        async with self._mutation_lock:
            pod_payload = json.loads(
                await self._run("get", "pod", name, "-n", namespace, "-o", "json")
            )
            actual_pool = (
                pod_payload.get("metadata", {})
                .get("labels", {})
                .get("platform.mbox.local/worker-pool")
            )
            if actual_pool != worker_pool:
                raise ValueError(
                    f"Worker Pod belongs to {actual_pool or 'no WorkerPool'}, not {worker_pool}"
                )
            runtime_payload = json.loads(await self._run("get", "agentruntime", "-o", "json"))
            bound = [
                item.get("metadata", {}).get("name", "unknown")
                for item in runtime_payload.get("items", [])
                if item.get("status", {}).get("workerPodName") == name
                and not item.get("metadata", {}).get("deletionTimestamp")
                and item.get("spec", {}).get("desiredState") != "Stopped"
            ]
            if bound:
                raise ValueError(
                    f"Worker Pod still has {len(bound)} Runtime(s): {', '.join(bound[:3])}"
                )
            await self._run("delete", "pod", name, "-n", namespace, "--wait=false")
            self._cache.clear()

    async def manage_agent_runtime(self, name: str, action: str) -> str:
        async with self._mutation_lock:
            runtime_payload = json.loads(await self._run("get", "agentruntime", name, "-o", "json"))
            metadata = runtime_payload.get("metadata", {})
            all_runtimes = json.loads(await self._run("get", "agentruntime", "-o", "json"))
            protected_by = next(
                (
                    item.get("metadata", {}).get("name", "unknown")
                    for item in all_runtimes.get("items", [])
                    if _is_active_recovery(item)
                    and (
                        item.get("metadata", {})
                        .get("annotations", {})
                        .get("platform.mbox.local/previous-runtime-id")
                        == name
                        or item.get("metadata", {}).get("name") == name
                    )
                ),
                None,
            )
            if protected_by and action in {"stop", "delete"}:
                raise ValueError(
                    f"AgentRuntime is protected by active Route recovery {protected_by}"
                )
            if metadata.get("deletionTimestamp") and action != "delete":
                raise ValueError("AgentRuntime is already terminating")
            if action == "delete":
                await self._run("delete", "agentruntime", name, "--wait=false")
                message = f"AgentRuntime {name} deletion submitted"
            else:
                desired_state = {"start": "Running", "stop": "Stopped"}.get(action)
                if desired_state is None:
                    raise ValueError(f"unsupported AgentRuntime action: {action}")
                patch = {"spec": {"desiredState": desired_state}}
                await self._run(
                    "patch",
                    "agentruntime",
                    name,
                    "--type=merge",
                    "-p",
                    json.dumps(patch, separators=(",", ":")),
                )
                message = f"AgentRuntime {name} desiredState set to {desired_state}"
            self._cache.clear()
            if action == "delete":
                message += (
                    "; Runtime will not be recreated unless a user explicitly creates it again"
                )
            return message

    async def inject_runtime_process_crash(self, namespace: str, name: str) -> str:
        async with self._mutation_lock:
            runtime_payload = json.loads(await self._run("get", "agentruntime", name, "-o", "json"))
            spec = runtime_payload.get("spec", {})
            status = runtime_payload.get("status", {})
            agent_id = spec.get("agentRef")
            worker_pod = status.get("workerPodName")
            if spec.get("desiredState") != "Running" or status.get("phase") != "Running":
                raise ValueError("AgentRuntime must be Running to simulate a process crash")
            if not agent_id or not worker_pod:
                raise ValueError("AgentRuntime has no assigned Agent or Worker Pod")
            path = (
                f"/api/v1/namespaces/{namespace}/pods/{worker_pod}:8080/proxy"
                f"/internal/agents/{agent_id}/runtimes/{name}/faults/process/crash"
            )
            result = json.loads(
                await self._run("create", "--raw", path, "-f", "-", input_text="{}")
            )
            self._cache.clear()
            return (
                f"Runtime {name} Agent Process {result['pid']} crash submitted; "
                "waiting for Manager recovery"
            )

    async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
        selected_namespace = namespace or self._settings.worker_namespace
        async with self._snapshot_lock:
            now = time.monotonic()
            cached = self._cache.get(selected_namespace)
            if cached and now - cached[0] < self._settings.snapshot_cache_seconds:
                return cached[1].model_copy(deep=True)
            try:
                snapshot = await self._collect_snapshot(selected_namespace)
            except (OSError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
                detail = f"{type(exc).__name__}: {exc}"
                if cached:
                    stale = cached[1].model_copy(deep=True)
                    stale.stale = True
                    stale.warning = detail
                    return stale
                return ClusterSnapshot(
                    collected_at=datetime.now(timezone.utc),
                    namespace=selected_namespace,
                    error=detail,
                )
            self._cache[selected_namespace] = (time.monotonic(), snapshot)
            return snapshot.model_copy(deep=True)

    async def gateway_components(self) -> list[ComponentView]:
        result = await self._run(
            "get", "deployments", "-n", self._settings.gateway_namespace, "-o", "json"
        )
        return [component for component in _components({}, json.loads(result))
                if component.role == "Gateway" and component.namespace != "not found"]

    async def _optional_gateway_deployments(self) -> str:
        try:
            return await self._run(
                "get", "deployments", "-n", self._settings.gateway_namespace, "-o", "json"
            )
        except (OSError, ValueError, TimeoutError):
            return "{}"

    async def _collect_snapshot(self, namespace: str) -> ClusterSnapshot:
        collected_at = datetime.now(timezone.utc)
        if self._settings.kubernetes_ssh_host:
            (
                context,
                runtime_output,
                pool_output,
                pod_output,
                platform_output,
                gateway_output,
                agent_output,
                revision_output,
                runtime_specs_output,
                node_output,
                all_pod_output,
            ) = await self._run_remote_batch(namespace)
        else:
            if self._settings.kubernetes_in_cluster:
                context = "in-cluster"
            else:
                context_output = await self._run("config", "current-context")
                context = self._settings.kubernetes_context or context_output.strip()
            (
                runtime_output,
                pool_output,
                pod_output,
                platform_output,
                gateway_output,
                agent_output,
                revision_output,
                runtime_specs_output,
                node_output,
                all_pod_output,
            ) = await asyncio.gather(
                self._run("get", "agentruntime", "-o", "json"),
                self._run("get", "workerpool", "-o", "json"),
                self._run(
                    "get",
                    "pods",
                    "-n",
                    namespace,
                    "-l",
                    "platform.mbox.local/worker-pool",
                    "-o",
                    "json",
                ),
                self._run(
                    "get",
                    "deployments",
                    "-n",
                    self._settings.platform_namespace,
                    "-o",
                    "json",
                ),
                self._optional_gateway_deployments(),
                self._run("get", "agent", "-o", "json"),
                self._run("get", "agentrevision", "-o", "json"),
                self._run(
                    "get",
                    "configmap",
                    "mboxmgr-runtime-specs",
                    "-n",
                    namespace,
                    "-o",
                    "json",
                    "--ignore-not-found",
                ),
                self._run("get", "nodes", "-o", "json"),
                self._run("get", "pods", "-A", "-o", "json"),
            )
        pod_payload = json.loads(pod_output)
        worker_capacities, worker_runtime_statuses = await asyncio.gather(
            self._collect_worker_capacities(namespace, pod_payload),
            self._collect_worker_runtime_statuses(namespace, pod_payload),
        )
        node_metrics = await self._collect_node_metrics()
        return _build_snapshot(
            collected_at,
            context,
            namespace,
            json.loads(runtime_output),
            pod_payload,
            json.loads(pool_output),
            json.loads(platform_output),
            json.loads(gateway_output),
            json.loads(agent_output),
            json.loads(revision_output),
            _json_object(runtime_specs_output),
            worker_capacities,
            worker_runtime_statuses,
            json.loads(node_output),
            json.loads(all_pod_output),
            node_metrics,
        )

    async def _collect_worker_capacities(
        self,
        namespace: str,
        pod_payload: dict[str, Any],
    ) -> dict[str, dict[str, Any]]:
        names = [
            item.get("metadata", {}).get("name")
            for item in pod_payload.get("items", [])
            if item.get("metadata", {}).get("name")
        ]
        requests = [
            self._run(
                "get",
                "--raw",
                f"/api/v1/namespaces/{namespace}/pods/{name}:8080/proxy/internal/capacity",
            )
            for name in names
        ]
        results = await asyncio.gather(*requests, return_exceptions=True)
        capacities: dict[str, dict[str, Any]] = {}
        for name, result in zip(names, results, strict=True):
            if isinstance(result, Exception):
                continue
            try:
                capacities[name] = json.loads(result)
            except json.JSONDecodeError:
                continue
        return capacities

    async def _collect_worker_runtime_statuses(
        self,
        namespace: str,
        pod_payload: dict[str, Any],
    ) -> dict[str, dict[str, dict[str, Any]]]:
        names = [
            item.get("metadata", {}).get("name")
            for item in pod_payload.get("items", [])
            if item.get("metadata", {}).get("name")
        ]
        requests = [
            self._run(
                "get",
                "--raw",
                f"/api/v1/namespaces/{namespace}/pods/{name}:8080/proxy/internal/runtimes",
            )
            for name in names
        ]
        results = await asyncio.gather(*requests, return_exceptions=True)
        statuses: dict[str, dict[str, dict[str, Any]]] = {}
        for name, result in zip(names, results, strict=True):
            if isinstance(result, Exception):
                continue
            try:
                items = json.loads(result).get("items", [])
            except (AttributeError, json.JSONDecodeError):
                continue
            statuses[name] = {
                item["runtime_id"]: item
                for item in items
                if isinstance(item, dict) and item.get("runtime_id")
            }
        return statuses

    async def _collect_node_metrics(self) -> dict[str, Any]:
        try:
            output = await self._run("get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes")
            payload = json.loads(output)
            return payload if isinstance(payload, dict) else {}
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError):
            return {}

    async def _run_remote_batch(self, namespace: str) -> tuple[str, ...]:
        def kubectl(*arguments: str) -> str:
            command = [self._settings.kubectl, *arguments]
            if self._settings.kubernetes_context:
                command.extend(("--context", self._settings.kubernetes_context))
            return shlex.join(command)

        context_command = (
            f"printf '%s\\n' {shlex.quote(self._settings.kubernetes_context)}"
            if self._settings.kubernetes_context
            else shlex.join([self._settings.kubectl, "config", "current-context"])
        )
        commands = [
            context_command,
            kubectl("get", "agentruntime", "-o", "json"),
            kubectl("get", "workerpool", "-o", "json"),
            kubectl(
                "get",
                "pods",
                "-n",
                namespace,
                "-l",
                "platform.mbox.local/worker-pool",
                "-o",
                "json",
            ),
            kubectl(
                "get",
                "deployments",
                "-n",
                self._settings.platform_namespace,
                "-o",
                "json",
            ),
            kubectl("get", "deployments", "-n", self._settings.gateway_namespace, "-o", "json")
            + " 2>/dev/null || printf '{}'",
            kubectl("get", "agent", "-o", "json"),
            kubectl("get", "agentrevision", "-o", "json"),
            kubectl(
                "get",
                "configmap",
                "mboxmgr-runtime-specs",
                "-n",
                namespace,
                "-o",
                "json",
                "--ignore-not-found",
            ),
            kubectl("get", "nodes", "-o", "json"),
            kubectl("get", "pods", "-A", "-o", "json"),
        ]
        markers = [f"__MBOX_MONITOR_SECTION_{index}__" for index in range(len(commands))]
        script_lines = ["set -e"]
        for marker, command in zip(markers, commands, strict=True):
            script_lines.extend((f"printf '\\n{marker}\\n'", command))
        ssh_command = [
            self._settings.ssh,
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={math.ceil(self._settings.command_timeout_seconds)}",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "ServerAliveCountMax=1",
            self._settings.kubernetes_ssh_host,
            "\n".join(script_lines),
        ]
        output = await self._execute(ssh_command, "remote kubectl batch")
        sections: list[str] = []
        for index, marker in enumerate(markers):
            start = output.find(marker)
            if start < 0:
                raise ValueError(f"remote kubectl output missing section {index}")
            start += len(marker)
            end = (
                output.find(markers[index + 1], start) if index + 1 < len(markers) else len(output)
            )
            sections.append(output[start:end].strip())
        return tuple(sections)

    async def _run(self, *arguments: str, input_text: str | None = None) -> str:
        kubectl_command = [self._settings.kubectl, *arguments]
        if self._settings.kubernetes_context and arguments[:2] != ("config", "current-context"):
            kubectl_command.extend(("--context", self._settings.kubernetes_context))
        command = (
            [
                self._settings.ssh,
                self._settings.kubernetes_ssh_host,
                shlex.join(kubectl_command),
            ]
            if self._settings.kubernetes_ssh_host
            else kubectl_command
        )
        return await self._execute(command, "kubectl", input_text=input_text)

    async def _execute(
        self, command: list[str], description: str, input_text: str | None = None
    ) -> str:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.PIPE if input_text is not None else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(input_text.encode() if input_text is not None else None),
                timeout=self._settings.command_timeout_seconds,
            )
        except TimeoutError:
            process.kill()
            await process.communicate()
            raise TimeoutError(
                f"{description} exceeded {self._settings.command_timeout_seconds}s"
            ) from None
        if process.returncode != 0:
            detail = stderr.decode(errors="replace").strip()
            raise ValueError(detail or f"{description} exited with {process.returncode}")
        return stdout.decode(errors="replace")


def _is_active_recovery(item: dict[str, Any]) -> bool:
    metadata = item.get("metadata", {})
    annotations = metadata.get("annotations", {})
    if not annotations.get("platform.mbox.local/route-id"):
        return False
    recovery_ready = next(
        (
            condition
            for condition in item.get("status", {}).get("conditions", [])
            if condition.get("type") == "RecoveryReady"
        ),
        None,
    )
    return not recovery_ready or recovery_ready.get("status") != "True"


def _json_object(output: str) -> dict[str, Any]:
    return json.loads(output) if output.strip() else {}


def _condition_summaries(conditions: list[dict[str, Any]]) -> list[str]:
    return [
        "{}={} ({})".format(
            condition.get("type", "Unknown"),
            condition.get("status", "Unknown"),
            condition.get("reason", "Unknown"),
        )
        for condition in conditions
    ]


def _runtime_replica_counts(payload: dict[str, Any] | None, field: str, name: str | None) -> dict[str, int]:
    actual = available = 0
    for runtime in (payload or {}).get("items", []):
        spec, status = runtime.get("spec", {}), runtime.get("status", {})
        if spec.get(field) != name or runtime.get("metadata", {}).get("deletionTimestamp"):
            continue
        actual += 1
        if spec.get("desiredState") == "Running" and status.get("phase") == "Running" and status.get("acceptingRequests"):
            available += 1
    return {"actual_replicas": actual, "available_replicas": available}


def _agents(payload: dict[str, Any], runtime_payload: dict[str, Any] | None = None) -> list[AgentView]:
    result: list[AgentView] = []
    for item in payload.get("items", []):
        metadata = item.get("metadata", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        result.append(
            AgentView(
                desired_replicas=sum(target.get("replicas", 0) for target in spec.get("revisions", [])),
                **_runtime_replica_counts(runtime_payload, "agentRef", metadata.get("name")),
                traffic_update=_traffic_update_annotation(metadata),
                agent_id=metadata.get("name", "unknown"),
                agent_name=spec.get("displayName") or metadata.get("name", "unknown"),
                agent_slug=spec.get("agentSlug"),
                serving_state=spec.get("servingState"),
                runtime_state=spec.get("runtimeState"),
                lifecycle_status=status.get("lifecycleStatus"),
                current_operation_id=status.get("currentOperationID"),
                restorable=status.get("offlineSnapshot") is not None,
                runtime_allocation_mode=spec.get("runtimeAllocationMode") or "shared",
                worker_pool=spec.get("workerPoolRef"),
                placement_policy=spec.get("placementPolicy"),
                revisions=[
                    AgentRevisionTargetView(
                        revision_ref=target.get("revisionRef", "unknown"),
                        traffic_weight=target.get("trafficWeight", 0),
                        replicas=target.get("replicas", 0),
                    )
                    for target in spec.get("revisions", [])
                ],
                ready_replicas=status.get("readyReplicas", 0),
                conditions=_condition_summaries(status.get("conditions", [])),
            )
        )
    return sorted(result, key=lambda agent: agent.agent_id)


def _traffic_update_annotation(metadata: dict[str, Any]) -> dict[str, Any] | None:
    try:
        value = json.loads((metadata.get("annotations") or {}).get("platform.mbox.local/traffic-update") or "null")
        return value if isinstance(value, dict) else None
    except (TypeError, ValueError):
        return {"phase": "Failed", "failed_stage": "ReadingState", "error": "切流状态记录损坏"}


def _agent_revisions(payload: dict[str, Any], agent_payload: dict[str, Any] | None = None, runtime_payload: dict[str, Any] | None = None) -> list[AgentRevisionView]:
    result: list[AgentRevisionView] = []
    for item in payload.get("items", []):
        metadata = item.get("metadata", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        result.append(
            AgentRevisionView(
                desired_replicas=sum(target.get("replicas", 0) for agent in (agent_payload or {}).get("items", []) for target in agent.get("spec", {}).get("revisions", []) if target.get("revisionRef") == metadata.get("name")),
                **_runtime_replica_counts(runtime_payload, "revisionRef", metadata.get("name")),
                revision_id=metadata.get("name", "unknown"),
                agent_id=spec.get("agentRef", "unknown"),
                version=spec.get("version"),
                runtime_spec_ref=spec.get("runtimeSpecRef"),
                lifecycle_state=spec.get("lifecycleState"),
                zero_traffic_action=(spec.get("zeroTrafficAction") or "").lower(),
                image=spec.get("image"),
                config_ref=(spec.get("configRef") or {}).get("name"),
                business_endpoints=[
                    BusinessEndpointView(
                        name=endpoint.get("name", "unknown"),
                        platform_path=endpoint.get("platformPath", ""),
                        runtime_path=endpoint.get("runtimePath", ""),
                        methods=endpoint.get("methods", []),
                    )
                    for endpoint in spec.get("businessEndpoints", [])
                    if endpoint.get("runtimePath")
                ],
                observed_generation=status.get("observedGeneration", 0),
                conditions=_condition_summaries(status.get("conditions", [])),
            )
        )
    return sorted(result, key=lambda revision: (revision.agent_id, revision.revision_id))


def _manager_runtime_specs(
    configmap_payload: dict[str, Any],
    pod_payload: dict[str, Any],
) -> list[ManagerRuntimeSpecView]:
    configmap_name = configmap_payload.get("metadata", {}).get("name")
    specs_by_name: dict[str, dict[str, Any]] = {}
    raw_specs = configmap_payload.get("data", {}).get("runtime-specs.json")
    if raw_specs:
        parsed = json.loads(raw_specs)
        specs_by_name = parsed.get("specs", {}) if isinstance(parsed, dict) else {}
    pools_by_spec: dict[str, set[str]] = {name: set() for name in specs_by_name}
    embedded_mock_pools: set[str] = set()
    for pod in pod_payload.get("items", []):
        metadata = pod.get("metadata", {})
        pool = metadata.get("labels", {}).get("platform.mbox.local/worker-pool")
        if not pool:
            continue
        pod_spec = pod.get("spec", {})
        mounted_configmaps = {
            volume.get("configMap", {}).get("name")
            for volume in pod_spec.get("volumes", [])
            if volume.get("configMap")
        }
        if configmap_name and configmap_name in mounted_configmaps:
            for name in specs_by_name:
                pools_by_spec[name].add(pool)
        manager = next(
            (
                container
                for container in pod_spec.get("containers", [])
                if container.get("name") == "manager"
            ),
            {},
        )
        registry_path = next(
            (
                env.get("value", "")
                for env in manager.get("env", [])
                if env.get("name") == "MBOX_MANAGER_RUNTIME_SPECS"
            ),
            "",
        )
        if registry_path.endswith("/app/mock/runtime-specs.json"):
            embedded_mock_pools.add(pool)
    result = [
        ManagerRuntimeSpecView(
            name=name,
            command_summary=_command_summary(spec),
            source=configmap_name or "ConfigMap",
            worker_pools=sorted(pools_by_spec[name]),
        )
        for name, spec in specs_by_name.items()
        if isinstance(spec, dict)
    ]
    if embedded_mock_pools and "agent-mock-v1" not in specs_by_name:
        result.append(
            ManagerRuntimeSpecView(
                name="agent-mock-v1",
                command_summary="{python_executable} -m mock.agent_process",
                source="Manager built-in registry",
                worker_pools=sorted(embedded_mock_pools),
            )
        )
    return sorted(result, key=lambda runtime_spec: runtime_spec.name)


def _command_summary(spec: dict[str, Any]) -> str:
    parts = [*spec.get("command", []), *spec.get("arguments", [])]
    summary = " ".join(str(part) for part in parts)
    return summary[:240] if summary else "未配置启动命令"


def _build_snapshot(
    collected_at: datetime,
    context: str,
    namespace: str,
    runtime_payload: dict[str, Any],
    pod_payload: dict[str, Any],
    worker_pool_payload: dict[str, Any] | None = None,
    platform_deployment_payload: dict[str, Any] | None = None,
    gateway_deployment_payload: dict[str, Any] | None = None,
    agent_payload: dict[str, Any] | None = None,
    revision_payload: dict[str, Any] | None = None,
    runtime_specs_payload: dict[str, Any] | None = None,
    worker_capacities: dict[str, dict[str, Any]] | None = None,
    worker_runtime_statuses: dict[str, dict[str, dict[str, Any]]] | None = None,
    node_payload: dict[str, Any] | None = None,
    all_pod_payload: dict[str, Any] | None = None,
    node_metrics: dict[str, Any] | None = None,
) -> ClusterSnapshot:
    runtimes: list[RuntimeView] = []
    worker_placements = {
        item.get("metadata", {}).get("name"): {
            "node_name": item.get("spec", {}).get("nodeName"),
            "node_ip": item.get("status", {}).get("hostIP"),
            "pod_ip": item.get("status", {}).get("podIP"),
        }
        for item in pod_payload.get("items", [])
        if item.get("metadata", {}).get("name")
    }
    runtime_counts: Counter[str] = Counter()
    active_runtime_counts: Counter[str] = Counter()
    runtime_ids_by_worker: dict[str, list[str]] = {}
    pool_runtime_counts: Counter[str] = Counter()
    pool_pending_counts: Counter[str] = Counter()
    runtime_states: Counter[str] = Counter()
    for item in runtime_payload.get("items", []):
        metadata = item.get("metadata", {})
        annotations = metadata.get("annotations", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        worker = status.get("workerPodName")
        worker_placement = worker_placements.get(worker, {})
        worker_pool = status.get("workerPoolRef") or spec.get("workerPoolRef")
        phase = (
            "Terminating" if metadata.get("deletionTimestamp") else status.get("phase") or "Unknown"
        )
        conditions = status.get("conditions", [])
        ready_condition = next(
            (condition for condition in conditions if condition.get("type") == "Ready"),
            None,
        )
        recovery_condition = next(
            (condition for condition in conditions if condition.get("type") == "RecoveryReady"),
            None,
        )
        recovery_epoch = annotations.get("platform.mbox.local/binding-epoch")
        try:
            recovery_epoch_value = int(recovery_epoch) if recovery_epoch is not None else None
        except (TypeError, ValueError):
            recovery_epoch_value = None
        manager_runtime = (
            (worker_runtime_statuses or {}).get(worker, {}).get(metadata.get("name"), {})
            if worker
            else {}
        )
        manager_phase = manager_runtime.get("state")
        if manager_phase and phase not in {"Draining", "Stopping", "Deleting", "Terminating"}:
            phase = str(manager_phase).capitalize()
        if worker:
            runtime_counts[worker] += 1
            if phase in {"Running", "Starting", "Restarting"}:
                active_runtime_counts[worker] += 1
            runtime_ids_by_worker.setdefault(worker, []).append(metadata.get("name", "unknown"))
        if worker_pool:
            pool_runtime_counts[worker_pool] += 1
            if phase.lower() == "pending":
                pool_pending_counts[worker_pool] += 1
        runtime_states[phase] += 1
        created_at = metadata.get("creationTimestamp")
        platform_started_at = status.get("startTime") or (
            ready_condition.get("lastTransitionTime")
            if ready_condition and ready_condition.get("status") == "True"
            else None
        )
        runtime_started_at = manager_runtime.get("running_at") or platform_started_at
        restart_count = manager_runtime.get("restart_count")
        if restart_count is None:
            restart_count = (
                manager_runtime.get("components", {}).get("agent", {}).get("restart_count", 0)
            )
        runtime_start_duration = manager_runtime.get("restart_duration_ms")
        if runtime_start_duration is None:
            runtime_start_duration = _startup_duration_ms(created_at, runtime_started_at)
        runtimes.append(
            RuntimeView(
                runtime_id=metadata.get("name", "unknown"),
                allocation_mode=spec.get("allocationMode", "Pool"),
                agent_id=spec.get("agentRef"),
                revision_id=spec.get("revisionRef"),
                desired_state=spec.get("desiredState", "Running"),
                placement_policy=spec.get("placementPolicy"),
                phase=phase,
                accepting_requests=bool(status.get("acceptingRequests", phase == "Running")),
                active_requests=int(status.get("activeRequests", 0) or 0),
                drain_started_at=status.get("drainStartedAt"),
                worker_pod=worker,
                worker_pool=worker_pool,
                worker_pod_uid=status.get("workerPodUID"),
                node_name=worker_placement.get("node_name"),
                node_ip=worker_placement.get("node_ip"),
                pod_ip=worker_placement.get("pod_ip"),
                created_at=created_at,
                started_at=runtime_started_at or created_at,
                startup_duration_ms=runtime_start_duration,
                process_started_at=manager_runtime.get("process_started_at"),
                queue_duration_ms=manager_runtime.get("queue_duration_ms"),
                dispatch_duration_ms=manager_runtime.get("dispatch_duration_ms"),
                agent_startup_duration_ms=manager_runtime.get("agent_startup_duration_ms"),
                restart_count=restart_count,
                observed_generation=status.get("observedGeneration", 0),
                conditions=[
                    "{}={} ({})".format(
                        condition.get("type", "Unknown"),
                        condition.get("status", "Unknown"),
                        condition.get("reason", "Unknown"),
                    )
                    for condition in conditions
                ],
                reason=ready_condition.get("reason") if ready_condition else None,
                message=(
                    manager_runtime.get("last_error")
                    or status.get("lastError")
                    or (ready_condition.get("message") if ready_condition else None)
                ),
                recovery_route_id=annotations.get("platform.mbox.local/route-id"),
                recovery_binding_epoch=recovery_epoch_value,
                recovery_previous_runtime_id=annotations.get(
                    "platform.mbox.local/previous-runtime-id"
                ),
                recovery_ready=bool(
                    recovery_condition and recovery_condition.get("status") == "True"
                ),
            )
        )

    workers: list[WorkerView] = []
    for item in pod_payload.get("items", []):
        metadata = item.get("metadata", {})
        labels = metadata.get("labels", {})
        annotations = metadata.get("annotations", {})
        status = item.get("status", {})
        spec = item.get("spec", {})
        container_statuses = status.get("containerStatuses", [])
        status_by_name = {container.get("name"): container for container in container_statuses}
        ready = sum(1 for container in container_statuses if container.get("ready"))
        total = len(container_statuses)
        name = metadata.get("name", "unknown")
        cpu_limit = sum(
            _cpu_millicores(container.get("resources", {}).get("limits", {}).get("cpu"))
            for container in spec.get("containers", [])
        )
        memory_limit = sum(
            _memory_bytes(container.get("resources", {}).get("limits", {}).get("memory"))
            for container in spec.get("containers", [])
        )
        manager_memory_limit = next(
            (
                _memory_bytes(container.get("resources", {}).get("limits", {}).get("memory"))
                for container in spec.get("containers", [])
                if container.get("name") == "manager"
            ),
            0,
        )
        manager_capacity = (worker_capacities or {}).get(name, {})
        workers.append(
            WorkerView(
                name=name,
                worker_pool=labels.get("platform.mbox.local/worker-pool"),
                worker_state=annotations.get("platform.mbox.local/worker-state"),
                uid=metadata.get("uid"),
                created_at=metadata.get("creationTimestamp"),
                started_at=status.get("startTime") or metadata.get("creationTimestamp"),
                startup_duration_ms=_startup_duration_ms(
                    metadata.get("creationTimestamp"), status.get("startTime")
                ),
                phase=status.get("phase"),
                ready=f"{ready}/{total}",
                pod_ip=status.get("podIP"),
                node=spec.get("nodeName"),
                node_ip=status.get("hostIP"),
                runtime_count=runtime_counts[name],
                runtime_ids=sorted(runtime_ids_by_worker.get(name, [])),
                manager_state=manager_capacity.get("manager_state"),
                manager_inventory_available=name in (worker_runtime_statuses or {}),
                manager_runtime_ids=sorted((worker_runtime_statuses or {}).get(name, {})),
                active_processes=manager_capacity.get(
                    "active_processes", active_runtime_counts[name]
                ),
                active_runtimes=manager_capacity.get(
                    "active_runtimes", active_runtime_counts[name]
                ),
                active_runtime_limit=manager_capacity.get("active_runtime_limit", 0),
                available_runtime_slots=manager_capacity.get("available_runtime_slots", 0),
                starts_in_progress=manager_capacity.get("starts_in_progress", 0),
                starts_pending=manager_capacity.get("starts_pending", 0),
                cpu_usage_millicores=float(manager_capacity.get("cpu_usage_millicores") or 0),
                memory_usage_bytes=manager_capacity.get("memory_usage_bytes", 0),
                cpu_limit_millicores=manager_capacity.get("allocatable_cpu_millicores", cpu_limit),
                memory_limit_bytes=(manager_capacity.get("memory_limit_bytes") or memory_limit),
                manager_memory_limit_bytes=manager_memory_limit,
                fault_injection_enabled=bool(
                    manager_capacity.get("fault_injection_enabled", False)
                ),
                agent_process_restarts=manager_capacity.get("agent_process_restarts", 0),
                containers=[
                    WorkerContainerView(
                        name=container.get("name", "unknown"),
                        image=container.get("image"),
                        ready=status_by_name.get(container.get("name"), {}).get("ready", False),
                        restart_count=status_by_name.get(container.get("name"), {}).get(
                            "restartCount", 0
                        ),
                        state=next(
                            iter(status_by_name.get(container.get("name"), {}).get("state", {})),
                            None,
                        ),
                        requests=container.get("resources", {}).get("requests", {}),
                        limits=container.get("resources", {}).get("limits", {}),
                    )
                    for container in spec.get("containers", [])
                ],
            )
        )

    runtimes.sort(
        key=lambda runtime: (
            runtime.worker_pool or "",
            runtime.worker_pod or "",
            runtime.runtime_id,
        )
    )
    workers.sort(key=lambda worker: (worker.worker_pool or "", worker.name))
    worker_pools = _worker_pools(
        worker_pool_payload or {}, pool_runtime_counts, pool_pending_counts
    )
    components = _components(platform_deployment_payload or {}, gateway_deployment_payload or {})
    nodes = _nodes(node_payload or {}, all_pod_payload or {}, node_metrics or {}, workers, runtimes)
    return ClusterSnapshot(
        collected_at=collected_at,
        context=context,
        namespace=namespace,
        agents=_agents(agent_payload or {}, runtime_payload),
        agent_revisions=_agent_revisions(revision_payload or {}, agent_payload, runtime_payload),
        runtime_specs=_manager_runtime_specs(runtime_specs_payload or {}, pod_payload),
        runtimes=runtimes,
        workers=workers,
        components=components,
        worker_pools=worker_pools,
        nodes=nodes,
        runtime_states=dict(sorted(runtime_states.items())),
    )


def _nodes(
    node_payload: dict[str, Any],
    all_pod_payload: dict[str, Any],
    metrics_payload: dict[str, Any],
    workers: list[WorkerView],
    runtimes: list[RuntimeView],
) -> list[NodeView]:
    pod_counts: Counter[str] = Counter()
    for pod in all_pod_payload.get("items", []):
        node_name = pod.get("spec", {}).get("nodeName")
        phase = pod.get("status", {}).get("phase")
        if node_name and phase not in {"Succeeded", "Failed"}:
            pod_counts[node_name] += 1
    worker_counts = Counter(worker.node for worker in workers if worker.node)
    runtime_counts = Counter(runtime.node_name for runtime in runtimes if runtime.node_name)
    metrics = {
        item.get("metadata", {}).get("name"): item.get("usage", {})
        for item in metrics_payload.get("items", [])
        if item.get("metadata", {}).get("name")
    }
    result: list[NodeView] = []
    for item in node_payload.get("items", []):
        metadata = item.get("metadata", {})
        status = item.get("status", {})
        spec = item.get("spec", {})
        name = metadata.get("name", "unknown")
        labels = metadata.get("labels", {})
        conditions = status.get("conditions", [])
        ready = next(
            (
                condition.get("status") == "True"
                for condition in conditions
                if condition.get("type") == "Ready"
            ),
            False,
        )
        internal_ip = next(
            (
                address.get("address")
                for address in status.get("addresses", [])
                if address.get("type") == "InternalIP"
            ),
            None,
        )
        roles = sorted(
            key.removeprefix("node-role.kubernetes.io/")
            for key in labels
            if key.startswith("node-role.kubernetes.io/")
        )
        usage = metrics.get(name)
        result.append(
            NodeView(
                name=name,
                internal_ip=internal_ip,
                ready=ready,
                schedulable=not bool(spec.get("unschedulable")),
                roles=roles,
                cpu_capacity_millicores=_cpu_millicores(status.get("allocatable", {}).get("cpu")),
                memory_capacity_bytes=_memory_bytes(status.get("allocatable", {}).get("memory")),
                cpu_usage_millicores=(_cpu_millicores(usage.get("cpu")) if usage else None),
                memory_usage_bytes=(_memory_bytes(usage.get("memory")) if usage else None),
                pod_count=pod_counts[name],
                worker_pod_count=worker_counts[name],
                runtime_count=runtime_counts[name],
                kubelet_version=status.get("nodeInfo", {}).get("kubeletVersion"),
                conditions=[
                    f"{condition.get('type', 'Unknown')}={condition.get('status', 'Unknown')}"
                    for condition in conditions
                    if condition.get("status") != "False"
                ],
            )
        )
    return sorted(result, key=lambda node: node.name)


def _worker_pools(
    payload: dict[str, Any],
    runtime_counts: Counter[str],
    pending_counts: Counter[str],
) -> list[WorkerPoolView]:
    pools: list[WorkerPoolView] = []
    for item in payload.get("items", []):
        metadata = item.get("metadata", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        capacity = spec.get("capacity", {})
        template_containers = spec.get("podTemplate", {}).get("spec", {}).get("containers", [])
        manager_template = next(
            (container for container in template_containers if container.get("name") == "manager"),
            {},
        )
        manager_resources = manager_template.get("resources", {})
        nginx_template = next(
            (container for container in template_containers if container.get("name") == "nginx"),
            {},
        )
        nginx_resources = nginx_template.get("resources", {})
        name = metadata.get("name", "unknown")
        agent_cpu_p95 = status.get("agentProcessCPUP95Milli")
        agent_memory_p95 = status.get("agentProcessMemoryP95Bytes")
        measured_limit = status.get("measuredStableRuntimeLimit", 0)
        matrix = _capacity_matrix(
            agent_cpu_p95,
            agent_memory_p95,
            status.get("managerOverheadBytes", 0),
            measured_limit,
        )
        pools.append(
            WorkerPoolView(
                name=name,
                min_replicas=spec.get("minReplicas", 0),
                max_replicas=spec.get("maxReplicas", 0),
                ready_pods=status.get("readyPods", 0),
                active_pods=status.get("activePods", 0),
                idle_pods=status.get("idlePods", 0),
                max_runtimes_per_pod=capacity.get("maxRuntimesPerPod", 0),
                max_streams_per_pod=capacity.get("maxStreamsPerPod", 0),
                max_concurrent_starts=_container_environment_integer(
                    manager_template,
                    "MBOX_MANAGER_MAX_CONCURRENT_STARTS",
                    1,
                ),
                manager_cpu_request_millicores=_cpu_millicores(
                    manager_resources.get("requests", {}).get("cpu")
                ),
                manager_cpu_limit_millicores=_cpu_millicores(
                    manager_resources.get("limits", {}).get("cpu")
                ),
                manager_memory_request_mebibytes=_memory_bytes(
                    manager_resources.get("requests", {}).get("memory")
                )
                // (1024**2),
                manager_memory_limit_mebibytes=_memory_bytes(
                    manager_resources.get("limits", {}).get("memory")
                )
                // (1024**2),
                nginx_cpu_request_millicores=_cpu_millicores(
                    nginx_resources.get("requests", {}).get("cpu")
                ),
                nginx_cpu_limit_millicores=_cpu_millicores(
                    nginx_resources.get("limits", {}).get("cpu")
                ),
                nginx_memory_request_mebibytes=_memory_bytes(
                    nginx_resources.get("requests", {}).get("memory")
                )
                // (1024**2),
                nginx_memory_limit_mebibytes=_memory_bytes(
                    nginx_resources.get("limits", {}).get("memory")
                )
                // (1024**2),
                runtime_count=runtime_counts[name],
                pending_runtimes=pending_counts[name],
                configured_runtime_limit=status.get("configuredRuntimeLimit", 0),
                measured_stable_runtime_limit=measured_limit,
                active_runtimes=status.get("activeRuntimes", 0),
                available_runtime_slots=status.get("availableRuntimeSlots", 0),
                cpu_limit_millicores=status.get("cpuLimitMilli", 0),
                memory_limit_bytes=status.get("memoryLimitBytes", 0),
                manager_overhead_bytes=status.get("managerOverheadBytes", 0),
                agent_cpu_p95_millicores=agent_cpu_p95,
                agent_memory_p95_bytes=agent_memory_p95,
                startup_p95_ms=status.get("agentStartupP95MS"),
                recommended_max_runtimes_per_pod=_recommended_runtime_limit(matrix),
                capacity_matrix=matrix,
            )
        )
    return sorted(pools, key=lambda pool: pool.name)


def _components(
    platform_payload: dict[str, Any], gateway_payload: dict[str, Any]
) -> list[ComponentView]:
    components: list[ComponentView] = []
    candidates = [
        (gateway_payload, "mboxgw", "Gateway"),
        (platform_payload, "mboxplatform-dispatcher", "Dispatcher"),
        (platform_payload, "mboxplatform-controller-manager", "Controller Manager"),
    ]
    for payload, expected_name, role in candidates:
        item = next(
            (
                deployment
                for deployment in payload.get("items", [])
                if deployment.get("metadata", {}).get("name") == expected_name
            ),
            None,
        )
        if item is None:
            components.append(
                ComponentView(
                    name=expected_name,
                    role=role,
                    namespace="not found",
                )
            )
            continue
        metadata = item.get("metadata", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        components.append(
            ComponentView(
                name=expected_name,
                role=role,
                namespace=metadata.get("namespace", "unknown"),
                desired_replicas=spec.get("replicas", 0),
                ready_replicas=status.get("readyReplicas", 0),
                available_replicas=status.get("availableReplicas", 0),
                updated_replicas=status.get("updatedReplicas", 0),
            )
        )
    return components


def _container_environment_integer(container: dict[str, Any], name: str, default: int) -> int:
    for item in container.get("env", []):
        if item.get("name") != name:
            continue
        try:
            return max(1, int(item.get("value", default)))
        except (TypeError, ValueError):
            return default
    return default


def _cpu_millicores(value: str | None) -> int:
    if not value:
        return 0
    try:
        if value.endswith("n"):
            return round(float(value[:-1]) / 1_000_000)
        if value.endswith("u"):
            return round(float(value[:-1]) / 1000)
        return round(float(value[:-1])) if value.endswith("m") else round(float(value) * 1000)
    except ValueError:
        return 0


def _startup_duration_ms(created_at: str | None, started_at: str | None) -> int | None:
    if not created_at or not started_at:
        return None
    try:
        created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        started = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    return max(0, round((started - created).total_seconds() * 1000))


def _memory_bytes(value: str | None) -> int:
    if not value:
        return 0
    suffixes = {
        "Ki": 1024,
        "Mi": 1024**2,
        "Gi": 1024**3,
        "Ti": 1024**4,
        "K": 1000,
        "M": 1000**2,
        "G": 1000**3,
    }
    try:
        for suffix, multiplier in suffixes.items():
            if value.endswith(suffix):
                return round(float(value[: -len(suffix)]) * multiplier)
        return round(float(value))
    except ValueError:
        return 0


def _capacity_matrix(
    cpu_p95_millicores: float | None,
    memory_p95_bytes: int | None,
    manager_overhead_bytes: int,
    measured_stable_limit: int,
) -> dict[str, int | None]:
    result: dict[str, int | None] = {}
    for label, memory_limit in {
        "512Mi": 512 * 1024**2,
        "1Gi": 1024**3,
        "2Gi": 2 * 1024**3,
        "4Gi": 4 * 1024**3,
    }.items():
        if not cpu_p95_millicores or not memory_p95_bytes:
            result[label] = None
            continue
        safety_margin = max(memory_limit // 10, 64 * 1024**2)
        cpu_capacity = int(1000 // cpu_p95_millicores)
        memory_capacity = max(
            0,
            (memory_limit - manager_overhead_bytes - safety_margin) // memory_p95_bytes,
        )
        candidates = [cpu_capacity, memory_capacity]
        if measured_stable_limit > 0:
            candidates.append(measured_stable_limit)
        result[label] = max(0, min(candidates))
    return result


def _recommended_runtime_limit(matrix: dict[str, int | None]) -> int | None:
    measured = [value for value in matrix.values() if value is not None and value > 0]
    if not measured:
        return None
    return max(1, int(min(measured) * 0.8))
