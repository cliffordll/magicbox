#!/usr/bin/env python3
"""Render APISIX traffic protection plugins into a route definition."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from urllib.parse import urlsplit


def positive_int(value: object, path: str, *, allow_zero: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{path} must be an integer")
    minimum = 0 if allow_zero else 1
    if value < minimum:
        raise ValueError(f"{path} must be >= {minimum}")
    return value


def load_json(path: Path) -> dict[str, object]:
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return value


def section(policy: dict[str, object], name: str) -> dict[str, object]:
    value = policy.get(name)
    if not isinstance(value, dict):
        raise ValueError(f"policy.{name} must be an object")
    return value


def render(
    route: dict[str, object], policy: dict[str, object], counter_group: str | None = None
) -> dict[str, object]:
    source = section(policy, "sourceIp")
    agent = section(policy, "agent")
    gateway = section(policy, "gateway")
    plugins = route.get("plugins")
    if not isinstance(plugins, dict):
        raise ValueError("route.plugins must be an object")

    plugins["limit-req"] = {
        "rate": positive_int(source.get("requestsPerSecond"), "sourceIp.requestsPerSecond"),
        "burst": positive_int(source.get("burst"), "sourceIp.burst", allow_zero=True),
        "key": "remote_addr",
        "key_type": "var",
        "policy": "local",
        "nodelay": True,
        "rejected_code": 429,
        "rejected_msg": "request rate limit exceeded",
    }
    limit_count = {
        "rules": [
            {
                "count": positive_int(agent.get("requests"), "agent.requests"),
                "time_window": positive_int(agent.get("windowSeconds"), "agent.windowSeconds"),
                "key": "$uri",
                "header_prefix": "Agent",
            },
            {
                "count": positive_int(gateway.get("requests"), "gateway.requests"),
                "time_window": positive_int(gateway.get("windowSeconds"), "gateway.windowSeconds"),
                "key": "$server_addr",
                "header_prefix": "Gateway",
            },
        ],
        "key_type": "var_combination",
        "policy": "local",
        "rejected_code": 429,
        "rejected_msg": "request quota exceeded",
        "show_limit_quota_header": True,
    }
    if counter_group:
        limit_count["group"] = counter_group
    plugins["limit-count"] = limit_count
    plugins["limit-conn"] = {
        "rules": [
            {
                "conn": positive_int(source.get("connections"), "sourceIp.connections"),
                "burst": positive_int(
                    source.get("connectionBurst"), "sourceIp.connectionBurst", allow_zero=True
                ),
                "key": "$remote_addr",
            },
            {
                "conn": positive_int(agent.get("connections"), "agent.connections"),
                "burst": positive_int(
                    agent.get("connectionBurst"), "agent.connectionBurst", allow_zero=True
                ),
                "key": "$uri",
            },
            {
                "conn": positive_int(gateway.get("connections"), "gateway.connections"),
                "burst": positive_int(
                    gateway.get("connectionBurst"), "gateway.connectionBurst", allow_zero=True
                ),
                "key": "$server_addr",
            },
        ],
        "default_conn_delay": 0.001,
        "only_use_default_delay": True,
        "policy": "local",
        "rejected_code": 429,
        "rejected_msg": "connection limit exceeded",
    }
    return route


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("route", type=Path)
    parser.add_argument("policy", type=Path)
    parser.add_argument("--counter-group")
    parser.add_argument("--upstream", help="Override the Dispatcher endpoint as host:port")
    args = parser.parse_args()
    try:
        rendered = render(load_json(args.route), load_json(args.policy), args.counter_group)
        if args.upstream is not None:
            if any(char.isspace() for char in args.upstream):
                raise ValueError("Dispatcher endpoint must use host:port")
            endpoint = urlsplit(f"//{args.upstream}")
            if (not endpoint.hostname or not endpoint.port or endpoint.username is not None
                    or endpoint.path or endpoint.query or endpoint.fragment):
                raise ValueError("Dispatcher endpoint must use host:port")
            upstream = rendered.get("upstream")
            if not isinstance(upstream, dict):
                raise ValueError("route.upstream must be an object")
            upstream["nodes"] = {args.upstream: 1}
    except (OSError, json.JSONDecodeError, ValueError) as error:
        print(f"cannot render route: {error}", file=sys.stderr)
        return 1
    json.dump(rendered, sys.stdout, indent=2)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
