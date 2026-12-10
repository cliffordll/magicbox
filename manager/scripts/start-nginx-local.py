"""Render the Worker Nginx configuration and run it locally."""

import argparse
import os
import re
import shutil
import subprocess
from ipaddress import ip_address
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_PREFIX = "MBOX_MANAGER_"


def setting(name: str, default: str = "") -> str:
    return os.environ.get(ENV_PREFIX + name) or default


def default_resolver() -> str:
    resolv_conf = Path("/etc/resolv.conf")
    if os.name != "nt" and resolv_conf.is_file():
        for line in resolv_conf.read_text(encoding="utf-8").splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[0] == "nameserver":
                return fields[1]
    return "127.0.0.1"


def render_config() -> Path:
    workspace = (ROOT / setting("WORKSPACE", ".mboxmgr")).resolve()
    port = int(setting("NGINX_PORT", "8090"))
    if not 1 <= port <= 65535:
        raise ValueError("MBOX_MANAGER_NGINX_PORT must be an integer between 1 and 65535")
    options = {
        "NGINX_LISTEN": f"127.0.0.1:{port}",
        "UPSTREAM": setting("UPSTREAM", "http://127.0.0.1:8080").rstrip("/"),
        "IDAM_UPSTREAM": setting("IDAM_UPSTREAM", "http://127.0.0.1:32101").rstrip("/"),
        "DNS_RESOLVER": setting("DNS_RESOLVER") or default_resolver(),
        "CLIENT_MAX_BODY_SIZE": setting("CLIENT_MAX_BODY_SIZE", "3072m"),
        "UI_ROOT": (ROOT / "mock" / "web").as_posix(),
        "WORKSPACE": workspace.as_posix(),
    }
    for name in ("UPSTREAM", "IDAM_UPSTREAM"):
        if not re.fullmatch(r"https?://[^/\s?#]+", options[name]):
            raise ValueError(f"{ENV_PREFIX}{name} must be an HTTP(S) origin without a path")
    ip_address(options["DNS_RESOLVER"])

    prefix = workspace / "nginx"
    for directory in ("logs", "temp"):
        (prefix / directory).mkdir(parents=True, exist_ok=True)
    config = (ROOT / "nginx" / "nginx.conf.template").read_text(encoding="utf-8")
    for name, value in options.items():
        config = config.replace("${" + ENV_PREFIX + name + "}", value)
    (prefix / "nginx.conf").write_text(config, encoding="utf-8", newline="\n")
    return prefix


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--test", action="store_true", help="validate the rendered configuration")
    mode.add_argument("--foreground", action="store_true", help="start Nginx in the foreground")
    mode.add_argument("--signal", choices=("reload", "quit", "stop"), help="signal a running Nginx")
    args = parser.parse_args()

    nginx = shutil.which("nginx")
    if nginx is None:
        parser.error("nginx must be available on PATH")
    try:
        prefix = render_config()
    except (OSError, ValueError) as error:
        parser.error(str(error))

    command = [nginx, "-p", prefix.as_posix() + "/", "-c", "nginx.conf"]
    if args.test:
        command.append("-t")
    elif args.foreground:
        command.extend(("-g", "daemon off; master_process off;"))
    elif args.signal:
        command.extend(("-s", args.signal))

    if os.name != "nt":
        os.execv(nginx, command)
    try:
        return subprocess.run(command, check=False).returncode
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
