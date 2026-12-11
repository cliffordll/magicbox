"""Test DNS recovery in an isolated Docker network, without restarting APISIX."""

import argparse
import http.server
import json
import re
import socket
import socketserver
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import NamedTuple

FAULT = Path("/tmp/dns-fault-mode")
DOMAIN = "dns-recovery.test"
WORKER_PID_HEADER = "X-Mbox-Test-Worker-PID"
DOCKER_TIMEOUT = 120
PHASE_TIMEOUT = 150
DNS_FAULT_TIMEOUT = 300
DNS_FAULT_OBSERVED = "DNS failure and empty upstream verified"


class DNS(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        data, sock = self.request
        if len(data) < 17:
            return
        end = data.find(b"\0", 12)
        if end < 0 or len(data) < end + 5:
            return
        question = data[12 : end + 5]
        if question[:-4].lower() != b"\x0cdns-recovery\x04test\0":
            return
        is_a = question[-4:] == b"\0\x01\0\x01"
        try:
            fault = FAULT.read_text(encoding="ascii").strip()
        except FileNotFoundError:
            fault = ""
        if fault == "timeout":
            return  # Drop the query entirely so APISIX hits its resolver timeout.
        failed = fault == "nxdomain"
        answer = b""
        if is_a and not failed:
            address = socket.inet_aton(sys.argv[2])
            answer = b"\xc0\x0c" + struct.pack("!HHIH", 1, 1, 1, len(address)) + address
        header = data[:2] + struct.pack(
            "!HHHHH", 0x8183 if failed else 0x8180, 1, bool(answer), 0, 0
        )
        sock.sendto(header + question + answer, self.client_address)


class Upstream(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"upstream-ok")


def run_fixture(address: str) -> None:
    with socketserver.UDPServer((address, 53), DNS) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        with http.server.ThreadingHTTPServer((address, 8080), Upstream) as upstream:
            upstream.serve_forever()


def docker(
    *args: str,
    check: bool = True,
    include_stderr: bool = False,
    deadline: float | None = None,
) -> str:
    timeout = DOCKER_TIMEOUT
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
        if timeout <= 0:
            raise subprocess.TimeoutExpired(["docker", *args], 0)
    return subprocess.run(
        ["docker", *args],
        check=check,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT if include_stderr else None,
        timeout=timeout,
    ).stdout.strip()


def container_ip(container: str) -> str:
    return docker(
        "inspect",
        "-f",
        "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
        container,
    )


PROBE = """
import json
import sys
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

def report(result, headers=None):
    print(json.dumps([result, headers.get(sys.argv[2]) if headers is not None else None]))

try:
    # Give the gateway enough time to exhaust its DNS retries and return 503.
    with urlopen(sys.argv[1], timeout=100) as response:
        report(str(response.status) if response.read() == b'upstream-ok' else 'unexpected body',
               response.headers)
except HTTPError as error:
    with error:
        report(str(error.code), error.headers)
except TimeoutError:
    report('transport error: timed out')
except URLError as error:
    report('transport error: timed out' if isinstance(error.reason, TimeoutError)
           else f'transport error: {error}')
except OSError as error:
    report(f'transport error: {error}')
"""


class ProbeResult(NamedTuple):
    response: str
    verified: str


def wait_for(
    probe, expected: str, phase: str, *, reject: str | None = None, deadline: float | None = None
) -> None:
    if deadline is None:
        deadline = time.monotonic() + PHASE_TIMEOUT
    result = ""
    while time.monotonic() < deadline:
        try:
            outcome = probe(deadline)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"{phase}: probe timed out before verifying {expected}") from exc
        result = outcome.verified
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(f"{phase}: probe returned {result!r} after the deadline")
        if reject is not None and outcome.response == reject:
            raise RuntimeError(
                f"{phase}: unexpectedly returned {outcome.response} after DNS recovery"
            )
        if result == expected:
            print(f"{phase}: {result}", flush=True)
            return
        time.sleep(min(0.5, remaining))
    raise RuntimeError(f"{phase}: expected {expected}, last response {result!r}")


def verify_recovery(probe, expected: str, path: str, resolved_ip: str, *, expect_stuck: bool) -> None:
    deadline = time.monotonic() + PHASE_TIMEOUT
    wait_for(
        probe,
        expected,
        f"{path}: DNS restored to {resolved_ip}",
        reject="200" if expect_stuck else None,
        deadline=deadline,
    )
    for attempt in range(1, 11):
        label = f"{path}: recovery probe {attempt}/10"
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{label}: recovery deadline exceeded")
        try:
            result = probe(deadline).verified
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"{label}: probe timed out within the recovery deadline") from exc
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{label}: probe returned {result!r} after the deadline")
        if result != expected:
            raise RuntimeError(f"{label}: expected {expected}, got {result}")


def check_probe_logs(
    logs: str,
    request_target: str,
    pid: str,
    result: str,
    resolved_ip: str | None,
    *,
    dns_fault: str | None = None,
) -> str:
    worker = re.compile(rf"\b{re.escape(pid)}#\d+:")
    request = f'request: "GET {request_target} HTTP/'
    lines = [
        line for line in logs.splitlines() if worker.search(line) and request in line
    ]
    if dns_fault is not None and result == "503":
        error_prefix = f"dns resolver domain: {DOMAIN} error: "
        errors = [
            line.split(error_prefix, 1)[1].split(", client:", 1)[0]
            for line in lines
            if error_prefix in line
        ]
        patterns = {
            "timeout": r"\b(?:time[ -]?out|timed out)\b",
            "nxdomain": r"\b(?:nxdomain|name error|server error:\s*3)\b",
        }
        observed_faults = {
            fault
            for fault, pattern in patterns.items()
            if any(re.search(pattern, error, re.IGNORECASE) for error in errors)
        }
        if observed_faults != {dns_fault}:
            return f"503 without proof of DNS {dns_fault} for {DOMAIN}"
    if resolved_ip is not None:
        resolved = re.compile(
            rf"dns resolver domain: {re.escape(DOMAIN)} to {re.escape(resolved_ip)}(?:,|\s|$)"
        )
        if not any(resolved.search(line) for line in lines):
            return f"{result} without proof of DNS resolution to {resolved_ip}"
    if result == "503" and not any(
        "failed to set upstream: no valid upstream node" in line for line in lines
    ):
        return "503 without proof of an empty upstream"
    return result


def timed_out_fault_request(logs: str, targets, pid: str, fault: str) -> str | None:
    """Find a timed-out client probe for which the worker logged the complete fault."""
    for target in targets:
        if check_probe_logs(logs, target, pid, "503", None, dns_fault=fault) == "503":
            return target
    return None


def test_image(
    image: str,
    fixture_image: str,
    fault: str = "nxdomain",
    *,
    expect_stuck: bool = False,
) -> None:
    network = f"mbox-dns-{uuid.uuid4().hex[:10]}"
    gateway, fixture = f"{network}-gw", f"{network}-fixture"
    with tempfile.TemporaryDirectory(prefix="mbox-dns-") as tmp:
        config, routes = Path(tmp) / "config.yaml", Path(tmp) / "apisix.yaml"
        docker("network", "create", "--internal", network)
        try:
            # Start the container before launching the server so Docker assigns its IP first.
            docker(
                "run",
                "-d",
                "--name",
                fixture,
                "--network",
                network,
                "-v",
                f"{Path(__file__).resolve()}:/fixture.py:ro",
                fixture_image,
                "sleep",
                "3600",
            )
            dns_ip = container_ip(fixture)
            docker("exec", "-d", fixture, "python", "/fixture.py", "--fixture", dns_ip)
            config.write_text(
                f"""apisix:
  node_listen: 9080
  enable_dev_mode: true
  enable_admin: false
  dns_resolver: ["{dns_ip}"]
  dns_resolver_valid: 1
  resolver_timeout: 1
nginx_config:
  worker_processes: 1
  error_log: /dev/stderr
  error_log_level: info
  http_server_configuration_snippet: |
    more_set_headers '{WORKER_PID_HEADER}: $pid';
deployment:
  role: data_plane
  role_data_plane:
    config_provider: yaml
""",
                encoding="utf-8",
            )
            routes.write_text(
                f"""routes:
  - id: inline-dns
    uri: /inline
    upstream:
      type: roundrobin
      nodes:
        "{DOMAIN}:8080": 1
  - id: referenced-dns
    uri: /referenced
    upstream_id: dns-upstream
upstreams:
  - id: dns-upstream
    type: roundrobin
    nodes:
      "{DOMAIN}:8080": 1
#END
""",
                encoding="utf-8",
            )
            docker(
                "run",
                "-d",
                "--name",
                gateway,
                "--network",
                network,
                "-v",
                f"{config}:/usr/local/apisix/conf/config.yaml:ro",
                "-v",
                f"{routes}:/usr/local/apisix/conf/apisix.yaml:ro",
                image,
            )
            gateway_ip = container_ip(gateway)
            worker_pid = None
            timed_out_targets: list[str] = []

            def logged_fault(dns_fault: str, deadline: float | None) -> ProbeResult | None:
                if not timed_out_targets or worker_pid is None:
                    return None
                logs = docker("logs", gateway, include_stderr=True, deadline=deadline)
                target = timed_out_fault_request(logs, timed_out_targets, worker_pid, dns_fault)
                if target is None:
                    return None
                print(f"{target}: gateway logged DNS {dns_fault} and empty upstream after client timeout")
                return ProbeResult("client timed out", DNS_FAULT_OBSERVED)

            def probe(
                path: str,
                *,
                dns_fault: str | None = None,
                resolved_ip: str | None = None,
                deadline: float | None = None,
            ) -> ProbeResult:
                nonlocal worker_pid
                if dns_fault is not None:
                    evidence = logged_fault(dns_fault, deadline)
                    if evidence is not None:
                        return evidence
                request_target = f"/{path}?probe={uuid.uuid4().hex}"
                result, pid = json.loads(
                    docker(
                        "exec",
                        fixture,
                        "python",
                        "-c",
                        PROBE,
                        f"http://{gateway_ip}:9080{request_target}",
                        WORKER_PID_HEADER,
                        deadline=deadline,
                    )
                )
                if result.startswith("transport error:"):
                    if dns_fault is not None and result == "transport error: timed out":
                        timed_out_targets.append(request_target)
                        print(f"{request_target}: client timed out; still waiting for gateway DNS evidence")
                        evidence = logged_fault(dns_fault, deadline)
                        if evidence is not None:
                            return evidence
                    elif dns_fault is not None or resolved_ip is not None:
                        raise RuntimeError(f"{path}: {result}")
                    return ProbeResult(result, result)
                if not pid or not pid.isascii() or not pid.isdecimal() or int(pid) <= 0:
                    raise RuntimeError(
                        f"{path}: response {result} has no valid worker PID"
                    )
                if worker_pid is None:
                    worker_pid = pid
                elif pid != worker_pid:
                    raise RuntimeError(
                        f"{path}: worker changed from PID {worker_pid} to {pid} (response {result})"
                    )
                if expect_stuck and resolved_ip is not None and result == "200":
                    # A response from the test backend disproves the stuck state
                    # even when DNS logs are missing or unavailable.
                    return ProbeResult(result, result)
                if (dns_fault is not None or resolved_ip is not None) and result in (
                    "200",
                    "503",
                ):
                    verified = check_probe_logs(
                        docker("logs", gateway, include_stderr=True, deadline=deadline),
                        request_target,
                        pid,
                        result,
                        resolved_ip,
                        dns_fault=dns_fault,
                    )
                    if dns_fault is not None and verified == "503":
                        print(f"{request_target}: HTTP 503 confirmed by gateway logs")
                        return ProbeResult(result, DNS_FAULT_OBSERVED)
                    return ProbeResult(result, verified)
                return ProbeResult(result, result)

            for path in ("inline", "referenced"):
                wait_for(
                    lambda deadline: probe(path, deadline=deadline), "200", f"{path}: initial"
                )
            docker(
                "exec",
                fixture,
                "sh",
                "-c",
                'printf "%s\\n" "$1" > "$2"',
                "dns-fault",
                fault,
                str(FAULT),
            )
            for path in ("inline", "referenced"):
                timed_out_targets.clear()
                wait_for(
                    lambda deadline: probe(path, dns_fault=fault, deadline=deadline),
                    DNS_FAULT_OBSERVED,
                    f"{path}: DNS {fault}",
                    deadline=time.monotonic() + DNS_FAULT_TIMEOUT,
                )
            docker("exec", fixture, "rm", str(FAULT))
            expected = "503" if expect_stuck else "200"
            for path in ("inline", "referenced"):
                verify_recovery(
                    lambda deadline: probe(path, resolved_ip=dns_ip, deadline=deadline),
                    expected,
                    path,
                    dns_ip,
                    expect_stuck=expect_stuck,
                )
                print(
                    f"{path}: 10/10 requests returned {expected} after resolving {dns_ip} "
                    f"on the same worker PID {worker_pid}"
                )
        except (RuntimeError, subprocess.SubprocessError):
            print(
                docker(
                    "logs", "--tail", "80", gateway, check=False, include_stderr=True
                ),
                file=sys.stderr,
            )
            raise
        finally:
            docker("rm", "--force", gateway, fixture, check=False)
            docker("network", "rm", network, check=False)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--fixture"]:
        run_fixture(sys.argv[2])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--image", required=True, help="MagicBox Gateway image to test")
        parser.add_argument("--fixture-image", default="python:3.12-alpine")
        parser.add_argument(
            "--fault", choices=("nxdomain", "timeout"), default="nxdomain"
        )
        parser.add_argument(
            "--expect-stuck",
            action="store_true",
            help="Require 503 with no valid upstream even after DNS has recovered (old image)",
        )
        args = parser.parse_args()
        test_image(
            args.image, args.fixture_image, args.fault, expect_stuck=args.expect_stuck
        )
