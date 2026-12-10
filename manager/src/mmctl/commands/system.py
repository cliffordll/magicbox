import argparse

from mmctl import client
from mmctl.output import print_capacity, print_manager_status, print_response


def configure(subparsers: argparse._SubParsersAction) -> None:
    subparsers.add_parser("health", help="Check Manager health")
    subparsers.add_parser("ready", help="Check whether Manager accepts new Runtimes")
    subparsers.add_parser("metrics", help="Print Prometheus metrics")
    subparsers.add_parser("capacity", help="Show MagicBox Manager Runtime capacity")
    subparsers.add_parser("status", help="Show control-plane Manager status")
    drain = subparsers.add_parser("drain", help="Reject new Runtimes and begin draining")
    drain.add_argument(
        "--wait",
        action="store_true",
        help="Wait for active Runtimes and pending starts to reach zero",
    )
    drain.add_argument(
        "--wait-timeout",
        type=float,
        default=35.0,
        help="Client wait timeout in seconds (default: %(default)s)",
    )


def run(args: argparse.Namespace) -> None:
    if args.group == "health":
        print_response(
            client.request("GET", "/internal/healthz", args.url, args.timeout),
            args.json_output,
        )
        return
    if args.group == "ready":
        print_response(
            client.request("GET", "/internal/readyz", args.url, args.timeout),
            args.json_output,
        )
        return
    if args.group == "capacity":
        print_capacity(
            client.request("GET", "/internal/capacity", args.url, args.timeout),
            args.json_output,
        )
        return
    if args.group == "status":
        print_manager_status(
            client.request("GET", "/internal/status", args.url, args.timeout),
            args.json_output,
        )
        return
    if args.group == "drain":
        path = "/internal/drain?wait=true" if args.wait else "/internal/drain"
        timeout = args.wait_timeout if args.wait else args.timeout
        print_manager_status(
            client.request("POST", path, args.url, timeout),
            args.json_output,
        )
        return
    print(client.request("GET", "/internal/metrics", args.url, args.timeout), end="")
