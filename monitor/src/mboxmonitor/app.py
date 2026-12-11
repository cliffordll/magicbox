import asyncio
import json
import uuid
from secrets import compare_digest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.security import HTTPBasic
from fastapi.staticfiles import StaticFiles
from pydantic import SecretStr

from mboxmonitor.config import Settings
from mboxmonitor.gateway import gateway_metrics
from mboxmonitor.loadtest import LoadTestManager
from mboxmonitor.models import (
    AgentDeletionRequest,
    AgentDetail,
    AgentOfflineRequest,
    AgentPage,
    AgentPageItem,
    AgentPublishRequest,
    AgentRestoreRequest,
    AgentRevisionTrafficUpdate,
    AgentRuntimeAction,
    AgentRuntimeBatchAction,
    AgentRuntimeBatchResult,
    AgentServingAction,
    ClusterMutationResult,
    ClusterSnapshot,
    ClusterSummary,
    LifecycleOperationResult,
    LoadTestRequest,
    LoadTestSnapshot,
    LoadTestSummary,
    RouteBindingView,
    RouteLifecycleAction,
    RuntimeDeletionRequest,
    RuntimeFaultRequest,
    StorageCleanupRequest,
    UIConfig,
    WorkerPodPage,
    WorkerPodRecreate,
    WorkerPodRuntimeDeletion,
    WorkerPodRuntimeDeletionResult,
    WorkerPodRuntimePage,
    WorkerPoolUpdate,
)
from mboxmonitor.monitor import KubernetesMonitor
from mboxmonitor.platform import PlatformAPIError, PlatformLifecycleClient
from mboxmonitor.storage import SQLiteStore


def validate_agent_startup_chain(cluster: ClusterSnapshot, agent_id: str) -> str | None:
    if cluster.error:
        return f"无法校验 Agent 启动链路：{cluster.error}"
    agent = next((item for item in cluster.agents if item.agent_id == agent_id), None)
    if agent is None:
        return f"Agent {agent_id} 不存在"
    if agent.serving_state != "Online":
        return f"Agent {agent_id} 未 Online，当前 servingState={agent.serving_state or 'Unknown'}"
    if agent.runtime_state != "Running":
        return f"Agent {agent_id} 未 Running，当前 runtimeState={agent.runtime_state or 'Unknown'}"
    if not agent.worker_pool:
        return f"Agent {agent_id} 缺少 WorkerPool"
    if not agent.revisions:
        return f"Agent {agent_id} 没有 Revision"
    if not any(target.traffic_weight > 0 for target in agent.revisions):
        return f"Agent {agent_id} 没有 trafficWeight 大于 0 的 Revision"
    revisions = {item.revision_id: item for item in cluster.agent_revisions}
    runtime_specs = {item.name: item for item in cluster.runtime_specs}
    for target in agent.revisions:
        revision = revisions.get(target.revision_ref)
        if revision is None:
            return f"Agent {agent_id} 引用的 Revision {target.revision_ref} 不存在"
        if revision.agent_id != agent_id:
            return f"Revision {revision.revision_id} 不属于 Agent {agent_id}"
        if not revision.runtime_spec_ref:
            return f"Revision {revision.revision_id} 缺少 runtimeSpecRef"
        runtime_spec = runtime_specs.get(revision.runtime_spec_ref)
        if runtime_spec is None or agent.worker_pool not in runtime_spec.worker_pools:
            return (
                f"Manager Runtime Specs 在 WorkerPool {agent.worker_pool} 中"
                f"不包含 {revision.runtime_spec_ref}"
            )
    return None


def create_app(
    settings: Settings | None = None,
    load_tests: LoadTestManager | None = None,
    monitor: KubernetesMonitor | None = None,
    platform_client: PlatformLifecycleClient | None = None,
    store: SQLiteStore | None = None,
) -> FastAPI:
    resolved_settings = settings or Settings()
    resolved_monitor = monitor or KubernetesMonitor(resolved_settings)
    resolved_store = store or SQLiteStore(
        resolved_settings.database_path,
        retention_days=resolved_settings.retention_days,
        retention_runs=resolved_settings.retention_runs,
        retention_max_bytes=resolved_settings.retention_max_bytes,
    )
    resolved_platform = platform_client
    platform_token = resolved_settings.platform_lifecycle_token
    if (resolved_platform is None and resolved_settings.platform_lifecycle_url
            and platform_token and platform_token.get_secret_value().strip()):
        resolved_platform = PlatformLifecycleClient(
            resolved_settings.platform_lifecycle_url,
            token=platform_token.get_secret_value(),
            actor=resolved_settings.platform_lifecycle_actor,
            timeout_seconds=resolved_settings.platform_request_timeout_seconds,
        )
    resolved_load_tests = load_tests or LoadTestManager(
        cluster_snapshot_provider=resolved_monitor.snapshot,
        store=resolved_store,
        platform_client=resolved_platform,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if load_tests is None:
            await asyncio.to_thread(resolved_store.initialize)
            resolved_load_tests.restore()
        yield
        await resolved_load_tests.shutdown()

    app = FastAPI(
        title="MagicBox 综合管理台",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
    )
    app.state.settings = resolved_settings
    app.state.load_tests = resolved_load_tests
    app.state.monitor = resolved_monitor
    app.state.platform = resolved_platform
    app.state.store = resolved_store

    basic = HTTPBasic(auto_error=False)

    def matches(candidate: str, configured: SecretStr | None) -> bool:
        if configured is None or not configured.get_secret_value():
            return False
        return compare_digest(candidate.encode(), configured.get_secret_value().encode())

    @app.middleware("http")
    async def disable_ui_cache(request: Request, call_next):
        path = request.url.path
        protected = path.startswith("/api/") and path != "/api/healthz"
        operator_page = path == "/" and "operator" in request.query_params
        request.state.operator = False
        if protected or operator_page or path == "/":
            try:
                credentials = await basic(request)
            except HTTPException:
                credentials = None
            if credentials:
                request.state.operator = (
                    credentials.username == "operator"
                    and matches(credentials.password, resolved_settings.operator_password)
                )
            viewer = bool(
                credentials and credentials.username == "viewer"
                and matches(credentials.password, resolved_settings.viewer_password)
            )
            unsafe = protected and request.method not in {"GET", "HEAD", "OPTIONS"}
            if (unsafe or operator_page) and resolved_settings.operator_password is None:
                return JSONResponse(
                    {"detail": "配置 MBOX_MONITOR_OPERATOR_PASSWORD 后可执行操作"}, status_code=403
                )
            if ((unsafe or operator_page) and not request.state.operator) or (
                resolved_settings.viewer_password is not None
                and not (viewer or request.state.operator)
            ):
                return JSONResponse(
                    {"detail": "需要相应的 MagicBox 登录凭据"},
                    status_code=401,
                    headers={"WWW-Authenticate": 'Basic realm="MagicBox"'},
                )
            if unsafe and (origin := request.headers.get("origin")):
                if origin != f"{request.url.scheme}://{request.url.netloc}":
                    return JSONResponse({"detail": "跨站操作已拒绝"}, status_code=403)
        response = await call_next(request)
        if request.url.path == "/" or request.url.path.startswith("/assets/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/api/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/config", response_model=UIConfig)
    async def ui_config(request: Request) -> UIConfig:
        return UIConfig(
            gateway_url=resolved_settings.default_gateway_url,
            runtime_ui_base_url=resolved_settings.runtime_ui_base_url,
            agent_id=resolved_settings.default_agent_id,
            business_path=resolved_settings.default_business_path,
            worker_namespace=resolved_settings.worker_namespace,
            cluster_write_enabled=resolved_settings.cluster_write_enabled and request.state.operator,
            lifecycle_controls_available=resolved_platform is not None,
        )

    @app.get("/api/overview/gateway")
    async def gateway_overview():
        deployments, metrics = await asyncio.gather(
            resolved_monitor.gateway_components(), gateway_metrics(resolved_settings),
            return_exceptions=True,
        )
        return {
            "deployments": [] if isinstance(deployments, Exception) else deployments,
            "deployment_error": "无法读取 Gateway Deployment" if isinstance(deployments, Exception) else None,
            "metrics": None if isinstance(metrics, Exception) else metrics,
            "metrics_error": "无法读取 Gateway 指标" if isinstance(metrics, Exception) else None,
        }

    @app.get("/api/overview/managers")
    async def manager_overview(namespace: str | None = Query(default=None)):
        cluster = await resolved_monitor.snapshot(namespace)
        return {
            "workers": cluster.workers,
            "stale": cluster.stale,
            "error": cluster.error or cluster.warning,
            "admin_urls": {worker.name: resolved_settings.manager_admin_urls[worker.name]
                           for worker in cluster.workers
                           if worker.name in resolved_settings.manager_admin_urls},
        }

    def require_cluster_write() -> None:
        if not resolved_settings.cluster_write_enabled:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="cluster writes are disabled; set MBOX_MONITOR_CLUSTER_WRITE_ENABLED=true",
            )

    def require_lifecycle_client(
        request: Request, *, require_write: bool = True
    ) -> PlatformLifecycleClient:
        if require_write:
            require_cluster_write()
        client = request.app.state.platform
        if client is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Platform lifecycle API is not configured",
            )
        return client

    def lifecycle_failure(exc: Exception) -> HTTPException:
        if isinstance(exc, PlatformAPIError):
            response_status = exc.status_code if 400 <= exc.status_code < 500 else 502
            return HTTPException(status_code=response_status, detail=exc.code)
        if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
            return HTTPException(status_code=504, detail="Platform lifecycle API timeout")
        return HTTPException(status_code=502, detail=str(exc))

    def locally_observed_route_bindings(request: Request) -> list[RouteBindingView]:
        load_test_manager = request.app.state.load_tests
        if not hasattr(load_test_manager, "list"):
            return []
        bindings: dict[str, RouteBindingView] = {}
        for run in load_test_manager.list():
            for route in run.routes:
                if not route.route_id or not route.runtime_id or route.route_id in bindings:
                    continue
                state = route.lifecycle_state or (
                    "Released" if route.released_verified else "Active"
                )
                bindings[route.route_id] = RouteBindingView(
                    route_id=route.route_id,
                    runtime_id=route.runtime_id,
                    agent_id=run.config.agent_id,
                    state=state,
                    stop_duration_ms=route.stop_duration_ms,
                    dormant_duration_ms=route.dormant_duration_ms,
                    restart_duration_ms=route.restart_duration_ms,
                    unavailable_duration_ms=route.unavailable_duration_ms,
                    client_wait_duration_ms=route.client_wait_duration_ms,
                    operation_id=route.lifecycle_operation_id,
                )
        return list(bindings.values())

    @app.patch("/api/workers/pools/{name}", response_model=ClusterMutationResult)
    async def update_worker_pool(
        name: str, payload: WorkerPoolUpdate, request: Request
    ) -> ClusterMutationResult:
        require_cluster_write()
        if name != payload.name:
            raise HTTPException(status_code=400, detail="path and payload WorkerPool names differ")
        try:
            await request.app.state.monitor.update_worker_pool(
                payload.name,
                payload.min_replicas,
                payload.max_replicas,
                payload.max_runtimes_per_pod,
                payload.max_streams_per_pod,
                payload.max_concurrent_starts,
                payload.manager_cpu_request_millicores,
                payload.manager_cpu_limit_millicores,
                payload.manager_memory_request_mebibytes,
                payload.manager_memory_limit_mebibytes,
                payload.nginx_cpu_request_millicores,
                payload.nginx_cpu_limit_millicores,
                payload.nginx_memory_request_mebibytes,
                payload.nginx_memory_limit_mebibytes,
            )
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ClusterMutationResult(message=f"WorkerPool {name} update submitted")

    @app.post("/api/workers/pods/{name}/recreate", response_model=ClusterMutationResult)
    async def recreate_worker_pod(
        name: str, payload: WorkerPodRecreate, request: Request
    ) -> ClusterMutationResult:
        require_cluster_write()
        if name != payload.name:
            raise HTTPException(status_code=400, detail="path and payload Worker Pod names differ")
        try:
            await request.app.state.monitor.recreate_worker_pod(
                payload.namespace, payload.name, payload.worker_pool
            )
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ClusterMutationResult(message=f"Worker Pod {name} recreation submitted")

    @app.post("/api/runtimes/{name}/actions", response_model=LifecycleOperationResult)
    async def manage_agent_runtime(
        name: str, payload: AgentRuntimeAction, request: Request
    ) -> LifecycleOperationResult:
        if name != payload.name:
            raise HTTPException(
                status_code=400, detail="path and payload AgentRuntime names differ"
            )
        try:
            result = await require_lifecycle_client(request).runtime_action(
                payload.name, payload.action
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        result.setdefault("actor", resolved_settings.platform_lifecycle_actor)
        return LifecycleOperationResult.model_validate(result)

    @app.post(
        "/api/agents/{agent_id}/serving/actions",
        response_model=LifecycleOperationResult,
    )
    async def manage_agent_serving(
        agent_id: str, payload: AgentServingAction, request: Request
    ) -> LifecycleOperationResult:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            result = await require_lifecycle_client(request).agent_serving_action(
                agent_id, payload.action
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        result.setdefault("actor", resolved_settings.platform_lifecycle_actor)
        return LifecycleOperationResult.model_validate(result)

    @app.post(
        "/api/runtimes/{name}/faults/process/crash",
        response_model=ClusterMutationResult,
    )
    async def inject_runtime_process_crash(
        name: str, payload: RuntimeFaultRequest, request: Request
    ) -> ClusterMutationResult:
        require_cluster_write()
        if name != payload.name:
            raise HTTPException(
                status_code=400, detail="path and payload AgentRuntime names differ"
            )
        try:
            message = await request.app.state.monitor.inject_runtime_process_crash(
                resolved_settings.worker_namespace, name
            )
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ClusterMutationResult(message=message)

    @app.post("/api/agents/{agent_id}/publish")
    async def publish_agent(
        agent_id: str, payload: AgentPublishRequest, request: Request
    ) -> dict[str, object]:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            publish_options = {
                key: value
                for key, value in {
                    "agent_name": payload.agent_name,
                    "agent_slug": payload.agent_slug,
                    "version": payload.version,
                    "image": payload.image,
                    "runtime_spec": payload.runtime_spec,
                    "runtime_allocation_mode": payload.runtime_allocation_mode,
                    "runtime_replicas": payload.runtime_replicas,
                    "parameters": payload.parameters,
                    "config_ref": payload.config_ref,
                    "secret_refs": payload.secret_refs or None,
                }.items()
                if value is not None
            }
            return await require_lifecycle_client(request).publish_agent(
                payload.agent_id,
                payload.worker_pool_id,
                **publish_options,
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc

    @app.get("/api/agents/slugs/{agent_slug}")
    async def agent_by_slug(agent_slug: str, request: Request) -> dict[str, object]:
        try:
            lifecycle = require_lifecycle_client(request, require_write=False)
            return await lifecycle.agent_by_slug(agent_slug)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc

    @app.put("/api/agents/{agent_id}/revisions/traffic")
    async def update_agent_revision_traffic(
        agent_id: str, payload: AgentRevisionTrafficUpdate, request: Request
    ) -> dict[str, object]:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            return await require_lifecycle_client(request).update_revision_traffic(
                agent_id,
                [target.model_dump() for target in payload.revisions],
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc

    @app.post("/api/agents/{agent_id}/runtimes/actions", response_model=AgentRuntimeBatchResult)
    async def manage_agent_runtimes(
        agent_id: str, payload: AgentRuntimeBatchAction, request: Request
    ) -> AgentRuntimeBatchResult:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        snapshot = await request.app.state.monitor.snapshot()
        expected_phase = "Stopped" if payload.action == "start" else "Running"
        targets = sorted(
            runtime.runtime_id
            for runtime in snapshot.runtimes
            if runtime.agent_id == agent_id and runtime.phase == expected_phase
        )
        if not targets:
            raise HTTPException(
                status_code=409,
                detail=f"Agent {agent_id} 没有可{payload.action}的 Runtime",
            )
        if len(targets) != payload.confirm_runtime_count:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Runtime 数量已变化：预览 {payload.confirm_runtime_count}，当前 {len(targets)}"
                ),
            )
        platform = require_lifecycle_client(request)
        operations: list[LifecycleOperationResult] = []
        failures: dict[str, str] = {}
        for runtime_id in targets:
            try:
                result = await platform.runtime_action(runtime_id, payload.action)
                operations.append(LifecycleOperationResult.model_validate(result))
            except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
                failures[runtime_id] = str(exc)
        return AgentRuntimeBatchResult(
            operation_id=f"batch-{uuid.uuid4().hex}",
            actor=resolved_settings.platform_lifecycle_actor,
            agent_id=agent_id,
            action=payload.action,
            target_ids=targets,
            operations=operations,
            result="partial_failed" if failures else "accepted",
            failures=failures,
        )

    @app.post(
        "/api/workers/pods/{name}/runtimes/deletions",
        response_model=WorkerPodRuntimeDeletionResult,
    )
    async def delete_worker_pod_runtimes(
        name: str, payload: WorkerPodRuntimeDeletion, request: Request
    ) -> WorkerPodRuntimeDeletionResult:
        if name != payload.worker_pod:
            raise HTTPException(status_code=400, detail="path and payload Worker Pod names differ")
        snapshot = await request.app.state.monitor.snapshot()
        targets = sorted(
            runtime.runtime_id
            for runtime in snapshot.runtimes
            if runtime.worker_pod == name and runtime.phase != "Terminating"
        )
        if not targets:
            raise HTTPException(status_code=409, detail=f"Worker Pod {name} 没有可删除的 Runtime")
        if len(targets) != payload.confirm_runtime_count:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Runtime 数量已变化：预览 {payload.confirm_runtime_count}，当前 {len(targets)}"
                ),
            )
        platform = require_lifecycle_client(request)
        operations: list[LifecycleOperationResult] = []
        failures: dict[str, str] = {}
        for runtime_id in targets:
            try:
                result = await platform.runtime_action(runtime_id, "delete")
                operations.append(LifecycleOperationResult.model_validate(result))
            except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
                failures[runtime_id] = str(exc)
        return WorkerPodRuntimeDeletionResult(
            operation_id=f"batch-{uuid.uuid4().hex}",
            actor=resolved_settings.platform_lifecycle_actor,
            worker_pod=name,
            target_ids=targets,
            operations=operations,
            result="partial_failed" if failures else "accepted",
            failures=failures,
        )

    @app.post("/api/routes/{route_id}/actions", response_model=LifecycleOperationResult)
    async def manage_route(
        route_id: str, payload: RouteLifecycleAction, request: Request
    ) -> LifecycleOperationResult:
        if route_id != payload.route_id:
            raise HTTPException(status_code=400, detail="path and payload Route IDs differ")
        try:
            platform = require_lifecycle_client(request)
            if payload.action == "wake":
                route_record = (await platform.statistics(route_id=route_id)).get("record", {})
                runtime_id = route_record.get("runtime_id") or route_record.get("runtimeId")
                if not runtime_id:
                    raise HTTPException(status_code=409, detail="Route 没有绑定 Runtime")
                runtime_record = (await platform.statistics(runtime_id=str(runtime_id))).get(
                    "record", {}
                )
                desired = (
                    runtime_record.get("desired_state")
                    or runtime_record.get("desiredState")
                    or runtime_record.get("spec", {}).get("desiredState")
                )
                phase = runtime_record.get("phase") or runtime_record.get("status", {}).get("phase")
                if desired != "Running" or phase != "Running":
                    raise HTTPException(
                        status_code=409,
                        detail=f"请先显式启动 Runtime {runtime_id}",
                    )
            result = await platform.route_action(payload.route_id, payload.action)
        except HTTPException:
            raise
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        result.setdefault("actor", resolved_settings.platform_lifecycle_actor)
        return LifecycleOperationResult.model_validate(result)

    @app.get("/api/platform/statistics")
    async def platform_statistics(
        request: Request,
        route_id: str | None = None,
        runtime_id: str | None = None,
        worker_pool_id: str | None = None,
        run_id: str | None = None,
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request, require_write=False).statistics(
                route_id=route_id,
                runtime_id=runtime_id,
                worker_pool_id=worker_pool_id,
                run_id=run_id,
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/runtimes/deletions/preview")
    async def preview_runtime_deletion(agent_id: str, request: Request) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request).preview_runtime_deletion(agent_id)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.get("/api/agents/{agent_id}/lifecycle")
    async def get_agent_lifecycle(agent_id: str, request: Request) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request, require_write=False).agent_status(
                agent_id
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/offline/preview")
    async def preview_agent_offline(agent_id: str, request: Request) -> JSONResponse:
        try:
            result = await require_lifecycle_client(
                request, require_write=False
            ).preview_agent_offline(agent_id)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/offline")
    async def create_agent_offline(
        agent_id: str, payload: AgentOfflineRequest, request: Request
    ) -> JSONResponse:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            result = await require_lifecycle_client(request).create_agent_offline(
                agent_id,
                payload.model_dump(exclude={"agent_id"}, exclude_none=True),
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.post("/api/agents/{agent_id}/restore")
    async def create_agent_restore(
        agent_id: str, payload: AgentRestoreRequest, request: Request
    ) -> JSONResponse:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            result = await require_lifecycle_client(request).create_agent_restore(
                agent_id,
                payload.model_dump(exclude={"agent_id"}),
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.get("/api/agents/{agent_id}/operations")
    async def get_agent_operation(
        agent_id: str, request: Request
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request, require_write=False).agent_operation(
                agent_id
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/runtimes/deletions")
    async def create_runtime_deletion(
        agent_id: str, payload: RuntimeDeletionRequest, request: Request
    ) -> JSONResponse:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            result = await require_lifecycle_client(request).create_runtime_deletion(
                agent_id,
                payload.model_dump(exclude={"agent_id"}),
                payload.idempotency_key,
            )
            await asyncio.to_thread(request.app.state.store.save_bulk_operation, result)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.get("/api/runtimes/deletions/operations")
    async def list_runtime_deletions(request: Request) -> JSONResponse:
        result = await asyncio.to_thread(request.app.state.store.load_bulk_operations)
        return JSONResponse(result)

    @app.get("/api/agents/{agent_id}/runtimes/deletions")
    async def get_runtime_deletion(
        agent_id: str, request: Request
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request, require_write=False).runtime_deletion(
                agent_id
            )
            await asyncio.to_thread(request.app.state.store.save_bulk_operation, result)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/runtimes/deletions:retry")
    async def retry_runtime_deletion(
        agent_id: str, request: Request
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request).retry_runtime_deletion(
                agent_id
            )
            await asyncio.to_thread(request.app.state.store.save_bulk_operation, result)
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.delete("/api/agents/{agent_id}")
    async def create_agent_deletion(
        agent_id: str, payload: AgentDeletionRequest, request: Request
    ) -> JSONResponse:
        if agent_id != payload.agent_id:
            raise HTTPException(status_code=400, detail="path and payload Agent IDs differ")
        try:
            result = await require_lifecycle_client(request).create_agent_deletion(
                agent_id,
                payload.model_dump(exclude={"agent_id"}),
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.get("/api/agents/{agent_id}/deletions")
    async def get_agent_deletion(
        agent_id: str, request: Request
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request, require_write=False).agent_deletion(
                agent_id
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result)

    @app.post("/api/agents/{agent_id}/deletions:retry")
    async def retry_agent_deletion(
        agent_id: str, request: Request
    ) -> JSONResponse:
        try:
            result = await require_lifecycle_client(request).retry_agent_deletion(
                agent_id
            )
        except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise lifecycle_failure(exc) from exc
        return JSONResponse(result, status_code=202)

    @app.get("/api/runtimes/deletions/operations/{operation_id}/export.csv")
    async def export_runtime_deletion(
        operation_id: str,
        request: Request,
        include_full_ids: bool = False,
    ) -> Response:
        try:
            content = await asyncio.to_thread(
                request.app.state.store.export_bulk_operation_csv,
                operation_id,
                include_full_ids=include_full_ids,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="operation not found") from exc
        return Response(
            content=content,
            media_type="text/csv; charset=utf-8",
            headers={
                "Content-Disposition": (f'attachment; filename="mboxmonitor-{operation_id[:16]}.csv"')
            },
        )

    @app.post(
        "/api/load/tests",
        response_model=LoadTestSnapshot,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def start_load_test(payload: LoadTestRequest, request: Request) -> LoadTestSnapshot:
        if payload.gateway_url != resolved_settings.default_gateway_url:
            raise HTTPException(status_code=422, detail="压测目标必须是服务端配置的 MagicBox Gateway")
        if payload.route_mode == "direct" and not payload.runtime_ids:
            raise HTTPException(status_code=422, detail="指定 Runtime 压测必须携带 Runtime ID")
        if payload.route_mode == "existing" and not payload.route_ids:
            raise HTTPException(
                status_code=422,
                detail="已有 Route 压测必须指定至少一个 Route ID",
            )
        if payload.route_mode == "create" and payload.route_ids:
            raise HTTPException(status_code=422, detail="创建新 Route 压测不能携带已有 Route ID")
        if payload.lifecycle_scenario or payload.release_after_lifecycle:
            raise HTTPException(
                status_code=422,
                detail="压测不会隐式休眠、启动或释放 Route；请使用显式资源操作",
            )
        if payload.route_mode == "direct":
            cluster = await request.app.state.monitor.snapshot(payload.worker_namespace)
            runtimes = {runtime.runtime_id: runtime for runtime in cluster.runtimes}
            for runtime_id in payload.runtime_ids:
                runtime = runtimes.get(runtime_id)
                if runtime is None:
                    raise HTTPException(status_code=409, detail=f"Runtime {runtime_id} 不存在")
                if runtime.agent_id != payload.agent_id:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Runtime {runtime_id} 不属于 Agent {payload.agent_id}",
                    )
                if runtime.phase != "Running":
                    raise HTTPException(
                        status_code=409,
                        detail=f"Runtime {runtime_id} 当前不是 Running",
                    )
        if payload.route_mode in {"create", "shared"}:
            cluster = await request.app.state.monitor.snapshot(payload.worker_namespace)
            startup_error = validate_agent_startup_chain(cluster, payload.agent_id)
            if startup_error:
                raise HTTPException(status_code=409, detail=startup_error)
        platform = request.app.state.platform if payload.route_mode == "existing" else None
        local_bindings = {
            binding.route_id: binding for binding in locally_observed_route_bindings(request)
        }
        for route_id in payload.route_ids:
            try:
                if platform is None:
                    binding = local_bindings.get(route_id)
                    runtime_id = binding.runtime_id if binding else None
                    route_state = binding.state if binding else None
                else:
                    route_record = (await platform.statistics(route_id=route_id)).get("record", {})
                    runtime_id = route_record.get("runtime_id") or route_record.get("runtimeId")
                    route_state = route_record.get("state")
                route_ready = route_state == "Active"
                if route_state == "Provisioning" and runtime_id and platform is not None:
                    runtime_record = (await platform.statistics(runtime_id=runtime_id)).get(
                        "record", {}
                    )
                    runtime_status = runtime_record.get("status") or {}
                    route_ready = (
                        runtime_record.get("phase") or runtime_status.get("phase")
                    ) == "Running"
                if not route_ready or not runtime_id:
                    raise HTTPException(
                        status_code=409,
                        detail=(f"Route {route_id} 不是 Active，且绑定的 Runtime 尚未 Running"),
                    )
            except HTTPException:
                raise
            except (PlatformAPIError, httpx.HTTPError, TimeoutError, ValueError) as exc:
                raise lifecycle_failure(exc) from exc
        return request.app.state.load_tests.start(payload)

    @app.get("/api/load/tests", response_model=list[LoadTestSnapshot])
    async def list_load_tests(request: Request) -> list[LoadTestSnapshot]:
        return request.app.state.load_tests.list()

    @app.get("/api/load/tests/summaries", response_model=list[LoadTestSummary])
    async def list_load_test_summaries(request: Request) -> list[LoadTestSummary]:
        return request.app.state.load_tests.summaries()

    @app.get("/api/load/tests/{run_id}", response_model=LoadTestSnapshot)
    async def get_load_test(run_id: str, request: Request) -> LoadTestSnapshot:
        snapshot = request.app.state.load_tests.get(run_id)
        if snapshot is None:
            raise HTTPException(status_code=404, detail="load test not found")
        return snapshot

    @app.get("/api/load/tests/{run_id}/export.csv")
    async def export_load_test(
        run_id: str,
        request: Request,
        include_full_ids: bool = False,
    ) -> Response:
        try:
            content = await asyncio.to_thread(
                request.app.state.store.export_run_csv,
                run_id,
                include_full_ids=include_full_ids,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="load test not found") from exc
        return Response(
            content=content,
            media_type="text/csv; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="mboxmonitor-{run_id[:8]}.csv"',
                "X-Content-Type-Options": "nosniff",
            },
        )

    @app.post("/api/storage/cleanup", response_model=ClusterMutationResult)
    async def cleanup_storage(
        payload: StorageCleanupRequest, request: Request
    ) -> ClusterMutationResult:
        removed = await asyncio.to_thread(request.app.state.store.cleanup)
        return ClusterMutationResult(message=f"Removed {removed} expired run(s)")

    @app.post("/api/load/tests/{run_id}/stop", response_model=LoadTestSnapshot)
    async def stop_load_test(run_id: str, request: Request) -> LoadTestSnapshot:
        snapshot = await request.app.state.load_tests.stop(run_id)
        if snapshot is None:
            raise HTTPException(status_code=404, detail="load test not found")
        return snapshot

    @app.delete("/api/load/tests/{run_id}", response_model=ClusterMutationResult)
    async def delete_load_test(run_id: str, request: Request) -> ClusterMutationResult:
        try:
            removed = await request.app.state.load_tests.delete(run_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not removed:
            raise HTTPException(status_code=404, detail="load test not found")
        return ClusterMutationResult(message=f"Load test {run_id} deleted")

    @app.delete("/api/load/tests", response_model=ClusterMutationResult)
    async def delete_finished_load_tests(request: Request) -> ClusterMutationResult:
        deleted, active = await request.app.state.load_tests.delete_finished()
        return ClusterMutationResult(
            message=f"已删除 {deleted} 个已结束任务；保留 {active} 个执行中任务"
        )

    @app.get("/api/cluster/summary", response_model=ClusterSummary)
    async def cluster_summary(
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
    ) -> ClusterSummary:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        agent_states: dict[str, int] = {}
        worker_states: dict[str, int] = {}
        for agent in snapshot.agents:
            state = agent.lifecycle_status or agent.serving_state or "Unknown"
            agent_states[state] = agent_states.get(state, 0) + 1
        for worker in snapshot.workers:
            state = worker.worker_state or worker.phase or "Unknown"
            worker_states[state] = worker_states.get(state, 0) + 1
        return ClusterSummary(
            collected_at=snapshot.collected_at,
            context=snapshot.context,
            namespace=snapshot.namespace,
            agent_count=len(snapshot.agents),
            worker_pod_count=len(snapshot.workers),
            runtime_count=len(snapshot.runtimes),
            ready_runtime_count=sum(runtime.phase == "Running" for runtime in snapshot.runtimes),
            agent_states=agent_states,
            worker_states=worker_states,
            runtime_states=snapshot.runtime_states,
            components=snapshot.components,
            worker_pools=snapshot.worker_pools,
            nodes=snapshot.nodes,
            stale=snapshot.stale,
            warning=snapshot.warning,
            error=snapshot.error,
        )

    @app.get("/api/agents", response_model=AgentPage)
    async def paged_agents(
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=1, le=100),
        keyword: str = Query(default="", max_length=128),
        lifecycle_status: str = Query(default="", alias="status", max_length=32),
        worker_pool: str = Query(default="", max_length=253),
    ) -> AgentPage:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        needle = keyword.strip().lower()
        expected_status = lifecycle_status.strip().lower()
        expected_pool = worker_pool.strip().lower()
        agents = [
            agent
            for agent in snapshot.agents
            if (
                not needle
                or needle in agent.agent_id.lower()
                or needle in (agent.agent_name or "").lower()
                or needle in (agent.agent_slug or "").lower()
            )
            and (
                not expected_status
                or expected_status
                == (agent.lifecycle_status or agent.serving_state or "Unknown").lower()
            )
            and (not expected_pool or expected_pool == (agent.worker_pool or "").lower())
        ]
        agents.sort(
            key=lambda agent: (
                (agent.agent_name or agent.agent_slug or agent.agent_id).lower(),
                agent.agent_id,
            )
        )
        total = len(agents)
        total_pages = (total + page_size - 1) // page_size
        start = (page - 1) * page_size
        page_agents = agents[start : start + page_size]
        page_agent_ids = {agent.agent_id for agent in page_agents}
        runtime_counts: dict[str, tuple[int, int]] = {}
        for runtime in snapshot.runtimes:
            if runtime.agent_id not in page_agent_ids:
                continue
            count, running = runtime_counts.get(runtime.agent_id, (0, 0))
            runtime_counts[runtime.agent_id] = (
                count + 1,
                running + int(runtime.phase == "Running"),
            )
        page_agents = [
            AgentPageItem(
                **agent.model_dump(),
                runtime_count=runtime_counts.get(agent.agent_id, (0, 0))[0],
                running_runtime_count=runtime_counts.get(agent.agent_id, (0, 0))[1],
            )
            for agent in page_agents
        ]
        return AgentPage(
            items=page_agents,
            revisions=[
                revision
                for revision in snapshot.agent_revisions
                if revision.agent_id in page_agent_ids
            ],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )

    @app.get("/api/agents/{agent_id}/details", response_model=AgentDetail)
    async def agent_details(
        agent_id: str,
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
    ) -> AgentDetail:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        agent = next((item for item in snapshot.agents if item.agent_id == agent_id), None)
        if agent is None:
            raise HTTPException(status_code=404, detail="agent not found")
        revisions = [
            revision for revision in snapshot.agent_revisions if revision.agent_id == agent_id
        ]
        runtimes = [runtime for runtime in snapshot.runtimes if runtime.agent_id == agent_id]
        runtime_ids = {runtime.runtime_id for runtime in runtimes}
        routes = [
            route
            for route in (snapshot.route_bindings or locally_observed_route_bindings(request))
            if route.runtime_id in runtime_ids
        ]
        return AgentDetail(
            agent=agent,
            revisions=revisions,
            runtimes=runtimes,
            route_bindings=routes,
        )

    @app.get("/api/workers/pods", response_model=WorkerPodPage)
    async def paged_worker_pods(
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=1, le=100),
        keyword: str = Query(default="", max_length=128),
        worker_state: str = Query(default="", alias="status", max_length=32),
        worker_pool: str = Query(default="", max_length=253),
    ) -> WorkerPodPage:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        needle = keyword.strip().lower()
        expected_state = worker_state.strip().lower()
        expected_pool = worker_pool.strip().lower()
        workers = [
            worker
            for worker in snapshot.workers
            if (
                not needle
                or needle in worker.name.lower()
                or needle in (worker.node or "").lower()
                or needle in (worker.pod_ip or "").lower()
            )
            and (
                not expected_state
                or expected_state == (worker.worker_state or worker.phase or "Unknown").lower()
            )
            and (not expected_pool or expected_pool == (worker.worker_pool or "").lower())
        ]
        workers.sort(key=lambda worker: ((worker.worker_pool or ""), worker.name))
        total = len(workers)
        total_pages = (total + page_size - 1) // page_size
        start = (page - 1) * page_size
        return WorkerPodPage(
            items=workers[start : start + page_size],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )

    @app.get(
        "/api/workers/pods/{name}/runtimes",
        response_model=WorkerPodRuntimePage,
    )
    async def worker_pod_runtimes(
        name: str,
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
    ) -> WorkerPodRuntimePage:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        if not any(worker.name == name for worker in snapshot.workers):
            raise HTTPException(status_code=404, detail="worker pod not found")
        agents = {agent.agent_id: agent for agent in snapshot.agents}
        runtimes = []
        for runtime in snapshot.runtimes:
            if runtime.worker_pod != name:
                continue
            agent = agents.get(runtime.agent_id or "")
            runtimes.append(
                runtime.model_copy(
                    update={
                        "agent_name": agent.agent_name if agent else None,
                        "agent_slug": agent.agent_slug if agent else None,
                    }
                )
            )
        runtimes.sort(key=lambda runtime: runtime.runtime_id)
        return WorkerPodRuntimePage(items=runtimes, total=len(runtimes))

    @app.get("/api/cluster", response_model=ClusterSnapshot)
    async def cluster_snapshot(
        request: Request,
        namespace: str | None = Query(default=None, pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"),
    ) -> ClusterSnapshot:
        snapshot = await request.app.state.monitor.snapshot(namespace)
        platform = request.app.state.platform
        if platform is None:
            snapshot.route_bindings = locally_observed_route_bindings(request)
            snapshot.route_visibility = (
                f"Showing {len(snapshot.route_bindings)} Routes observed by this UI; "
                "Platform lifecycle API is not configured"
            )
            return snapshot
        route_ids = request.app.state.load_tests.known_route_ids()
        if not route_ids:
            snapshot.route_visibility = "No Route IDs have been observed by this UI instance"
            return snapshot

        async def fetch_route(route_id: str) -> RouteBindingView | None:
            try:
                envelope = await platform.statistics(route_id=route_id)
                return RouteBindingView.model_validate(envelope.get("record", {}))
            except (PlatformAPIError, httpx.HTTPError, ValueError):
                return None

        bindings = await asyncio.gather(*(fetch_route(route_id) for route_id in route_ids))
        snapshot.route_bindings = sorted(
            (binding for binding in bindings if binding is not None),
            key=lambda binding: (binding.agent_id or "", binding.route_id),
        )
        snapshot.route_visibility = (
            f"Showing {len(snapshot.route_bindings)}/{len(route_ids)} Routes observed by this UI"
        )
        return snapshot

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(resolved_settings.static_dir / "index.html")

    app.mount(
        "/assets",
        StaticFiles(directory=resolved_settings.static_dir),
        name="assets",
    )
    return app


app = create_app()
