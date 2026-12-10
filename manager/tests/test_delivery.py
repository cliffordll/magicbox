import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_nginx_exposes_runtime_apis_but_not_manager_control_plane() -> None:
    config = (ROOT / "nginx" / "nginx.conf.template").read_text(encoding="utf-8")

    assert "client_max_body_size ${MBOX_MANAGER_CLIENT_MAX_BODY_SIZE};" in config
    assert "(?<runtime_api>/.*)" in config
    assert "runtimes/[^/]+/internal(?:/.*)?$" in config
    assert "location ^~ /assets/" in config
    assert "try_files $uri /index.html;" in config
    assert 'alias "${MBOX_MANAGER_UI_ROOT}/assets/$runtime_asset";' in config
    assert "sub_filter " not in config
    assert "proxy_pass http://127.0.0.1:$agent_port" in config
    assert "proxy_set_header Upgrade $http_upgrade" in config
    assert "location = /_mboxmgr_request_context" in config
    assert "internal;" in config
    assert "location ^~ /internal/" in config
    assert "location /internal/" not in config
    assert "rewrite ^ /stream" not in config
    assert "$http_referer" not in config
    assert "rewrite ^/agents/[^/]+/runtimes/[^/]+(/.*)$ $1 break" in config
    assert "rewrite ^/agents/[^/]+/runtimes/[^/]+/api(?:" not in config
    assert "location ~ ^/agents/(?<session_agent_id>" in config
    assert "/internal/agent-ui/session" in config
    assert "AGENT_UI_SESSION" not in config
    assert "resolver ${MBOX_MANAGER_DNS_RESOLVER} valid=10s ipv6=off;" in config
    assert "set $idam_upstream ${MBOX_MANAGER_IDAM_UPSTREAM};" in config
    assert config.count("proxy_pass $idam_upstream;") == 2
    assert "proxy_pass ${MBOX_MANAGER_IDAM_UPSTREAM};" not in config

    startup = (ROOT / "scripts" / "start-nginx-container.sh").read_text(
        encoding="utf-8"
    )
    assert 'MBOX_MANAGER_IDAM_UPSTREAM:-http://127.0.0.1:32101' in startup
    assert 'MBOX_MANAGER_CLIENT_MAX_BODY_SIZE:-3072m' in startup
    assert "${MBOX_MANAGER_CLIENT_MAX_BODY_SIZE}" in startup
    assert "proxy_set_header Authorization $effective_authorization" in config
    assert "proxy_set_header X-Agent-Auth-Method $effective_auth_method" in config


@pytest.fixture
def e2e_module():
    path = ROOT / "scripts" / "e2e-runtime.py"
    spec = importlib.util.spec_from_file_location("mboxmgr_e2e_runtime", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_e2e_runtime_url_escapes_identifiers(e2e_module) -> None:
    assert (
        e2e_module.runtime_url(
            "http://manager:8080/",
            "agent/name",
            "runtime name",
        )
        == "http://manager:8080/internal/agents/agent%2Fname/runtimes/runtime%20name"
    )


def test_e2e_parameter_rejects_ambiguous_values(e2e_module) -> None:
    assert e2e_module.parse_parameter("tenant_id=tenant-a") == ("tenant_id", "tenant-a")
    with pytest.raises(Exception, match="NAME=VALUE"):
        e2e_module.parse_parameter("tenant_id")


def test_e2e_uses_unique_runtime_and_conditional_cleanup(e2e_module, monkeypatch) -> None:
    monkeypatch.setattr(
        sys, "argv", ["e2e-runtime.py", "--agent-id", "agent-e2e", "--runtime-spec", "spec-e2e"]
    )
    created_ids = []
    stopped_urls = []

    def call(method, url, payload=None, timeout=10):
        if url.endswith("?create_only=true"):
            assert method == "POST"
            created_ids.append(payload["runtime_id"])
            return 202, {"runtime_id": payload["runtime_id"], "generation": 1}
        if "/stop?" in url:
            assert method == "POST"
            stopped_urls.append(url)
            return 200, {"state": "stopped"}
        return 200, {"state": "running", "generation": 1}

    monkeypatch.setattr(e2e_module, "call_json", call)
    assert e2e_module.main() == e2e_module.main() == 0
    assert len(set(created_ids)) == 2
    assert all(
        url.endswith(f"/{runtime_id}/stop?expected_generation=1")
        for runtime_id, url in zip(created_ids, stopped_urls, strict=True)
    )
