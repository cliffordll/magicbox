import json
from collections.abc import Sequence


def print_json(payload: str) -> None:
    try:
        value = json.loads(payload)
    except json.JSONDecodeError:
        print(payload)
        return
    print(json.dumps(value, ensure_ascii=False, indent=2))


def print_table(headers: Sequence[str], rows: Sequence[Sequence[object]]) -> None:
    values = [["-" if value is None else str(value) for value in row] for row in rows]
    widths = [len(header) for header in headers]
    for row in values:
        widths = [max(width, len(value)) for width, value in zip(widths, row, strict=True)]
    print("  ".join(header.ljust(width) for header, width in zip(headers, widths, strict=True)))
    print("  ".join("-" * width for width in widths))
    for row in values:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths, strict=True)))


def runtime_row(runtime: dict[str, object]) -> list[object]:
    component = runtime.get("components", {}).get("agent", {}) if runtime.get("components") else {}
    capabilities = runtime.get("capabilities", {})
    enabled = (
        ",".join(sorted(name for name, value in capabilities.items() if value))
        if isinstance(capabilities, dict)
        else ""
    )
    return [
        runtime.get("agent_id"),
        runtime.get("runtime_id"),
        runtime.get("runtime_spec"),
        runtime.get("generation", 1),
        runtime.get("state"),
        component.get("restart_count", 0),
        runtime.get("pid", component.get("pid")),
        runtime.get("port", component.get("port")),
        runtime.get("started_at"),
        enabled or "-",
        str(runtime.get("last_error") or "-")[:120],
    ]


def print_human(payload: str) -> None:
    try:
        value = json.loads(payload)
    except json.JSONDecodeError:
        print(payload)
        return
    if isinstance(value, dict) and isinstance(value.get("items"), list):
        items = value["items"]
        if not items:
            print("No Runtimes.")
            return
        print_table(
            [
                "AGENT ID",
                "RUNTIME ID",
                "RUNTIME SPEC",
                "GENERATION",
                "STATE",
                "RESTARTS",
                "PID",
                "PORT",
                "STARTED AT",
                "CAPABILITIES",
                "LAST ERROR",
            ],
            map(runtime_row, items),
        )
        return
    if isinstance(value, dict) and {"stdout", "stderr"} <= value.keys():
        printed = False
        for stream in ("stdout", "stderr"):
            content = value[stream]
            if content:
                if printed:
                    print()
                print(f"==> {stream} <==")
                print(content)
                printed = True
        if not printed:
            print("No logs.")
        return
    if isinstance(value, dict) and "runtime_id" in value:
        print_table(
            [
                "AGENT ID",
                "RUNTIME ID",
                "RUNTIME SPEC",
                "GENERATION",
                "STATE",
                "RESTARTS",
                "PID",
                "PORT",
                "STARTED AT",
                "CAPABILITIES",
                "LAST ERROR",
            ],
            [runtime_row(value)],
        )
        return
    if isinstance(value, dict):
        print_table(["KEY", "VALUE"], [[key, item] for key, item in value.items()])
        return
    print(value)


def print_response(payload: str, json_output: bool) -> None:
    if json_output:
        print_json(payload)
    else:
        print_human(payload)


def print_capacity(payload: str, json_output: bool) -> None:
    if json_output:
        print_json(payload)
        return
    value = json.loads(payload)
    print_table(
        [
            "STATE",
            "ACTIVE",
            "LIMIT",
            "AVAILABLE",
            "STARTING",
            "PENDING",
            "LEDGER",
            "DELTA",
            "START LIMIT",
            "PER AGENT",
        ],
        [
            [
                value.get("manager_state", "unknown"),
                value["active_runtimes"],
                value["active_runtime_limit"],
                value["available_runtime_slots"],
                value["starts_in_progress"],
                value["starts_pending"],
                "ok" if value.get("capacity_consistent", True) else "error",
                value.get("capacity_inconsistency", 0),
                value["concurrent_start_limit"],
                value["per_agent_runtime_limit"],
            ]
        ],
    )
    if "statistics_version" in value:
        print()
        print_table(
            ["SAMPLED AT", "CPU LIMIT (m)", "CPU USED (m)", "MEM LIMIT", "MEM USED"],
            [
                [
                    value.get("captured_at", "-"),
                    value.get("allocatable_cpu_millicores", "-"),
                    value.get("cpu_usage_millicores", "-"),
                    value.get("memory_limit_bytes", "-"),
                    value.get("memory_usage_bytes", "-"),
                ]
            ],
        )
        print_table(
            ["MANAGER RSS", "AGENT RSS", "AGENT PSS", "PROCESSES"],
            [
                [
                    value.get("manager_memory_bytes", "-"),
                    value.get("agent_process_memory_bytes", "-"),
                    value.get("agent_process_pss_bytes", "-"),
                    value.get("active_processes", 0),
                ]
            ],
        )


def print_manager_status(payload: str, json_output: bool) -> None:
    if json_output:
        print_json(payload)
        return
    value = json.loads(payload)
    capacity = value["capacity"]
    print_table(
        ["MANAGER ID", "STATE", "STARTED AT", "CAPTURED AT", "ACTIVE", "AVAILABLE"],
        [
            [
                value["manager_instance_id"],
                value["state"],
                value["started_at"],
                value["captured_at"],
                capacity["active_runtimes"],
                capacity["available_runtime_slots"],
            ]
        ],
    )
    runtimes = value.get("runtimes", [])
    if not runtimes:
        print("\nNo Runtimes.")
        return
    print()
    print_table(
        [
            "AGENT ID",
            "RUNTIME ID",
            "RUNTIME SPEC",
            "GENERATION",
            "STATE",
            "RESTARTS",
            "PID",
            "PORT",
            "STARTED AT",
            "CAPABILITIES",
            "LAST ERROR",
        ],
        map(runtime_row, runtimes),
    )


def print_agents(payload: str, json_output: bool) -> None:
    if json_output:
        print_json(payload)
        return
    value = json.loads(payload)
    items = value["items"]
    if not items:
        print("No Agents.")
        return
    print_table(
        [
            "AGENT ID",
            "RUNTIMES",
            "STARTING",
            "RUNNING",
            "RESTARTING",
            "PAUSED",
            "STOPPED",
            "FAILED",
            "INTERRUPTED",
        ],
        [
            [
                item["agent_id"],
                item["runtime_count"],
                item.get("starting_count", 0),
                item["running_count"],
                item.get("restarting_count", 0),
                item["paused_count"],
                item["stopped_count"],
                item["failed_count"],
                item.get("interrupted_count", 0),
            ]
            for item in items
        ],
    )
