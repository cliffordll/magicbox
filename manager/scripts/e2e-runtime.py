#!/usr/bin/env python3
"""Run a bounded MagicBox Manager Runtime smoke test against an existing Worker."""

from __future__ import annotations

import argparse
import json
import time
from urllib import error, parse, request
from uuid import uuid4


class RequestError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def call_json(
    method: str,
    url: str,
    payload: dict[str, object] | None = None,
    timeout: float = 10,
) -> tuple[int, dict[str, object]]:
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = request.Request(url, data=body, headers=headers, method=method)
    try:
        with request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except error.HTTPError as exc:
        raw = exc.read()
        try:
            detail = json.loads(raw).get("detail", raw.decode(errors="replace"))
        except json.JSONDecodeError:
            detail = raw.decode(errors="replace")
        raise RequestError(exc.code, str(detail)) from exc
    except error.URLError as exc:
        raise RuntimeError(f"request failed: {exc.reason}") from exc


def runtime_url(manager_url: str, agent_id: str, runtime_id: str | None = None) -> str:
    agent = parse.quote(agent_id, safe="")
    result = f"{manager_url.rstrip('/')}/internal/agents/{agent}/runtimes"
    if runtime_id is not None:
        result += f"/{parse.quote(runtime_id, safe='')}"
    return result


def parse_parameter(value: str) -> tuple[str, str]:
    name, separator, parameter_value = value.partition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("parameter must use NAME=VALUE")
    return name, parameter_value


def wait_for_terminal_start(
    url: str,
    deadline: float,
    interval: float,
    expected_generation: int,
) -> dict[str, object]:
    last_state = ""
    while time.monotonic() < deadline:
        _, status = call_json("GET", url)
        if status.get("generation") != expected_generation:
            raise RuntimeError("Runtime generation has changed")
        state = str(status.get("state", "unknown"))
        if state != last_state:
            print(f"Runtime 状态：{state}")
            last_state = state
        if state == "running":
            return status
        if state in {"failed", "stopped", "interrupted"}:
            raise RuntimeError(
                f"Runtime did not start: state={state}, last_error={status.get('last_error')}"
            )
        time.sleep(interval)
    raise TimeoutError("Runtime startup timed out")


def probe(url: str, timeout: float) -> None:
    req = request.Request(url, method="GET")
    try:
        with request.urlopen(req, timeout=timeout) as response:
            response.read(4096)
            if not 200 <= response.status < 400:
                raise RuntimeError(f"business probe returned HTTP {response.status}")
    except error.URLError as exc:
        raise RuntimeError(f"business probe failed: {exc}") from exc
    print(f"业务探测通过：{url}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manager-url", default="http://127.0.0.1:8080")
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--runtime-id", help="Runtime ID (default: unique ID for this run)")
    parser.add_argument("--runtime-spec", required=True)
    parser.add_argument("--generation", type=int, default=1)
    parser.add_argument("--param", action="append", type=parse_parameter, default=[])
    parser.add_argument("--startup-timeout", type=float, default=180)
    parser.add_argument("--poll-interval", type=float, default=2)
    parser.add_argument(
        "--probe-url-template",
        help="Optional URL containing {agent_id} and {runtime_id}",
    )
    parser.add_argument("--keep-runtime", action="store_true")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.generation < 1:
        raise SystemExit("--generation must be at least 1")

    runtime_id = args.runtime_id if args.runtime_id is not None else f"runtime-e2e-{uuid4().hex}"
    collection_url = runtime_url(args.manager_url, args.agent_id)
    item_url = runtime_url(args.manager_url, args.agent_id, runtime_id)
    created = False
    try:
        payload: dict[str, object] = {
            "runtime_id": runtime_id,
            "runtime_spec": args.runtime_spec,
            "generation": args.generation,
            "parameters": dict(args.param),
        }
        status_code, accepted = call_json(
            "POST",
            f"{collection_url}?create_only=true",
            payload,
            timeout=15,
        )
        if status_code != 202:
            raise RuntimeError(f"expected a newly accepted Runtime, got HTTP {status_code}")
        if (
            accepted.get("runtime_id") != runtime_id
            or accepted.get("generation") != args.generation
        ):
            raise RuntimeError("Manager returned an unexpected Runtime identity")
        created = True
        print(f"Runtime 创建已接受：{accepted.get('runtime_id')}")

        status = wait_for_terminal_start(
            item_url,
            time.monotonic() + args.startup_timeout,
            args.poll_interval,
            args.generation,
        )
        component = status.get("components", {}).get("agent", {})
        print(f"Runtime 已运行：pid={component.get('pid')} port={component.get('port')}")

        call_json("GET", f"{args.manager_url.rstrip('/')}/internal/status")
        call_json("GET", f"{args.manager_url.rstrip('/')}/internal/capacity")
        if args.probe_url_template:
            probe(
                args.probe_url_template.format(
                    agent_id=parse.quote(args.agent_id, safe=""),
                    runtime_id=parse.quote(runtime_id, safe=""),
                ),
                timeout=15,
            )
        print("MagicBox Manager Runtime E2E 通过")
        return 0
    except Exception:
        if created:
            try:
                _, logs = call_json("GET", f"{item_url}/logs?tail=100&stream=all")
                stderr = str(logs.get("stderr", "")).strip()
                if stderr:
                    print("失败前 stderr（最多 100 行）：")
                    print(stderr)
            except Exception as log_error:
                print(f"读取诊断日志失败：{log_error}")
        raise
    finally:
        if created and not args.keep_runtime:
            try:
                stop_url = f"{item_url}/stop?expected_generation={args.generation}"
                call_json("POST", stop_url, timeout=15)
                print("测试 Runtime 已停止")
            except Exception as stop_error:
                print(f"警告：测试 Runtime 停止失败：{stop_error}")


if __name__ == "__main__":
    raise SystemExit(main())
