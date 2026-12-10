import argparse
import os
import sys
from collections.abc import Sequence
from importlib.metadata import PackageNotFoundError, version
from typing import NoReturn

from mmctl.client import CLIError
from mmctl.commands import agent, runtime, system

DEFAULT_URL = "http://127.0.0.1:8080"


def package_version() -> str:
    try:
        return version("mboxmgr")
    except PackageNotFoundError:
        return "unknown"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mmctl",
        description="Inspect and manage MagicBox Manager Runtime instances.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {package_version()}")
    parser.add_argument(
        "--url",
        default=os.getenv("MBOX_MANAGER_URL", DEFAULT_URL),
        help="Manager base URL (default: %(default)s)",
    )
    parser.add_argument(
        "--timeout",
        default=5.0,
        type=float,
        help="HTTP timeout (default: %(default)s)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Print machine-readable JSON instead of the default table",
    )

    groups = parser.add_subparsers(dest="group", required=True)
    system.configure(groups)
    agent.configure(groups)
    runtime.configure(groups)
    return parser


def fail(message: str) -> NoReturn:
    print(f"mmctl: error: {message}", file=sys.stderr)
    raise SystemExit(1)


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.group in {
            "health",
            "ready",
            "metrics",
            "capacity",
            "status",
            "drain",
        }:
            system.run(args)
        elif args.group == "agent":
            agent.run(args)
        else:
            runtime.run(args)
    except CLIError as exc:
        fail(str(exc))
    return 0
