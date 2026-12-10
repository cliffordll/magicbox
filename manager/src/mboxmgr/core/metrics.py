"""Prometheus metrics exposed by MagicBox Manager."""

from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest

from mboxmgr.core.resources import ResourceSnapshot

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
REGISTRY = CollectorRegistry()

LOCAL_RUNTIMES = Gauge(
    "mboxmgr_local_runtimes",
    "Number of runtimes managed by this process.",
    registry=REGISTRY,
)
RUNTIME_RECORDS = Gauge(
    "mboxmgr_runtime_records",
    "Number of persistent Runtime records loaded by this Manager.",
    registry=REGISTRY,
)
RUNTIME_ACTIVE_PROCESSES = Gauge(
    "mboxmgr_runtime_active_processes",
    "Number of live Agent Runtime processes.",
    registry=REGISTRY,
)
RUNTIME_STOPPED_RECORDS = Gauge(
    "mboxmgr_runtime_stopped_records",
    "Number of persistent Runtime records in stopped state.",
    registry=REGISTRY,
)
RUNTIME_LIFECYCLE_OPERATIONS = Counter(
    "mboxmgr_runtime_lifecycle_operations",
    "Number of bounded Runtime lifecycle operations.",
    ["action", "outcome"],
    registry=REGISTRY,
)
RUNTIME_STARTS_IN_PROGRESS = Gauge(
    "mboxmgr_runtime_starts_in_progress",
    "Number of Agent Process starts currently in progress.",
    registry=REGISTRY,
)
RUNTIME_START_REJECTED = Counter(
    "mboxmgr_runtime_start_rejected",
    "Number of Runtime start requests rejected by local protection.",
    ["reason"],
    registry=REGISTRY,
)
CAPACITY_LEDGER_INCONSISTENCY = Gauge(
    "mboxmgr_capacity_ledger_inconsistency",
    "Absolute slot discrepancy in the Runtime capacity ledger.",
    registry=REGISTRY,
)
ALLOCATABLE_CPU_MILLICORES = Gauge(
    "mboxmgr_allocatable_cpu_millicores",
    "CPU quota available to this Manager cgroup in millicores.",
    registry=REGISTRY,
)
MEMORY_LIMIT_BYTES = Gauge(
    "mboxmgr_memory_limit_bytes",
    "Memory limit of this Manager cgroup in bytes.",
    registry=REGISTRY,
)
CPU_USAGE_MILLICORES = Gauge(
    "mboxmgr_cpu_usage_millicores",
    "Recent aggregate CPU usage of this Manager cgroup in millicores.",
    registry=REGISTRY,
)
MEMORY_USAGE_BYTES = Gauge(
    "mboxmgr_memory_usage_bytes",
    "Current aggregate memory usage of this Manager cgroup in bytes.",
    registry=REGISTRY,
)
MANAGER_MEMORY_BYTES = Gauge(
    "mboxmgr_manager_memory_bytes",
    "Current MagicBox Manager process RSS in bytes.",
    registry=REGISTRY,
)
AGENT_PROCESS_MEMORY_BYTES = Gauge(
    "mboxmgr_agent_process_memory_bytes",
    "Aggregate RSS of live Agent Runtime processes in bytes.",
    registry=REGISTRY,
)
AGENT_PROCESS_PSS_BYTES = Gauge(
    "mboxmgr_agent_process_pss_bytes",
    "Aggregate proportional set size of live Agent Runtime processes in bytes.",
    registry=REGISTRY,
)
CGROUP_OOM_EVENTS = Gauge(
    "mboxmgr_cgroup_oom_events",
    "Cumulative cgroup OOM kill events observed by this Manager.",
    registry=REGISTRY,
)
MANAGER_STATE = Gauge(
    "mboxmgr_manager_state",
    "Current MagicBox Manager lifecycle state as a one-hot gauge.",
    ["state"],
    registry=REGISTRY,
)


def set_manager_state(state: str) -> None:
    for candidate in ("ready", "draining", "shutting_down"):
        MANAGER_STATE.labels(state=candidate).set(candidate == state)


def set_resource_metrics(snapshot: ResourceSnapshot) -> None:
    values = (
        (ALLOCATABLE_CPU_MILLICORES, snapshot.allocatable_cpu_millicores),
        (MEMORY_LIMIT_BYTES, snapshot.memory_limit_bytes),
        (CPU_USAGE_MILLICORES, snapshot.cpu_usage_millicores),
        (MEMORY_USAGE_BYTES, snapshot.memory_usage_bytes),
        (MANAGER_MEMORY_BYTES, snapshot.manager_memory_bytes),
        (AGENT_PROCESS_MEMORY_BYTES, snapshot.agent_process_memory_bytes),
        (AGENT_PROCESS_PSS_BYTES, snapshot.agent_process_pss_bytes),
        (CGROUP_OOM_EVENTS, snapshot.oom_events),
    )
    for gauge, value in values:
        gauge.set(value if value is not None else float("nan"))


def render_metrics() -> bytes:
    return generate_latest(REGISTRY)
