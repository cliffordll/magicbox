import argparse
from urllib.parse import quote, urlencode

from mmctl import client
from mmctl.output import print_response


def tail_lines(value: str) -> int:
    lines = int(value)
    if not 1 <= lines <= 10_000:
        raise argparse.ArgumentTypeError("tail must be between 1 and 10000")
    return lines


def runtime_parameter(value: str) -> tuple[str, str]:
    name, separator, parameter_value = value.partition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("param must use NAME=VALUE")
    return name, parameter_value


def positive_generation(value: str) -> int:
    generation = int(value)
    if generation < 1:
        raise argparse.ArgumentTypeError("generation must be at least 1")
    return generation


def configure(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser("runtime", help="Manage Agent Runtime instances")
    actions = parser.add_subparsers(dest="runtime_command", required=True)

    list_parser = actions.add_parser("list", help="List Runtime instances")
    list_parser.add_argument("--agent-id", help="Only show Runtimes for this Agent")

    start_parser = actions.add_parser("start", help="Start a new Runtime for an Agent")
    start_parser.add_argument("agent_id")
    start_parser.add_argument("--runtime-id", required=True)
    start_parser.add_argument("--runtime-spec", required=True)
    start_parser.add_argument("--generation", type=positive_generation, default=1)
    start_parser.add_argument(
        "--param",
        action="append",
        default=[],
        type=runtime_parameter,
        metavar="NAME=VALUE",
        help="Runtime parameter declared by the selected Spec; repeat as needed",
    )

    for command in ("status", "stop", "wake", "reset", "delete", "pause", "resume"):
        command_parser = actions.add_parser(command, help=f"{command.title()} a Runtime")
        command_parser.add_argument("agent_id")
        command_parser.add_argument("runtime_id")

    logs_parser = actions.add_parser("logs", help="Show Runtime logs")
    logs_parser.add_argument("agent_id")
    logs_parser.add_argument("runtime_id")
    logs_parser.add_argument("--tail", type=tail_lines, default=200)
    logs_parser.add_argument("--stream", choices=("all", "stdout", "stderr"), default="all")


def run(args: argparse.Namespace) -> None:
    if args.runtime_command == "list":
        query = urlencode({"agent_id": args.agent_id}) if args.agent_id else ""
        path = f"/internal/runtimes?{query}" if query else "/internal/runtimes"
        print_response(client.request("GET", path, args.url, args.timeout), args.json_output)
        return

    agent_id = quote(args.agent_id, safe="")
    collection_path = f"/internal/agents/{agent_id}/runtimes"
    if args.runtime_command == "start":
        payload = {
            "runtime_id": args.runtime_id,
            "runtime_spec": args.runtime_spec,
            "generation": args.generation,
        }
        if args.param:
            payload["parameters"] = dict(args.param)
        print_response(
            client.request(
                "POST",
                collection_path,
                args.url,
                args.timeout,
                payload,
            ),
            args.json_output,
        )
        return

    runtime_id = quote(args.runtime_id, safe="")
    runtime_path = f"{collection_path}/{runtime_id}"
    if args.runtime_command == "logs":
        query = urlencode({"tail": args.tail, "stream": args.stream})
        print_response(
            client.request("GET", f"{runtime_path}/logs?{query}", args.url, args.timeout),
            args.json_output,
        )
        return

    if args.runtime_command == "status":
        method = "GET"
        path = runtime_path
    elif args.runtime_command == "delete":
        method = "DELETE"
        path = runtime_path
    else:
        method = "POST"
        action = "start" if args.runtime_command == "wake" else args.runtime_command
        path = f"{runtime_path}/{action}"
    print_response(client.request(method, path, args.url, args.timeout), args.json_output)
