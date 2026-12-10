import argparse
from urllib.parse import quote

from mmctl import client
from mmctl.output import print_agents, print_response


def configure(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser("agent", help="Inspect Agent identities")
    actions = parser.add_subparsers(dest="agent_command", required=True)
    actions.add_parser("list", help="List registered Agents")

    status_parser = actions.add_parser("status", help="Show Agent aggregate status")
    status_parser.add_argument("agent_id")

    runtimes_parser = actions.add_parser("runtimes", help="List Runtimes for an Agent")
    runtimes_parser.add_argument("agent_id")


def run(args: argparse.Namespace) -> None:
    if args.agent_command == "list":
        print_agents(
            client.request("GET", "/internal/agents", args.url, args.timeout),
            args.json_output,
        )
        return

    agent_id = quote(args.agent_id, safe="")
    suffix = "/runtimes" if args.agent_command == "runtimes" else ""
    print_response(
        client.request("GET", f"/internal/agents/{agent_id}{suffix}", args.url, args.timeout),
        args.json_output,
    )
