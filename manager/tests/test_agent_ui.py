from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from mboxmgr.routers import agent_ui
from mboxmgr.runtimes.dependencies import get_runtime_manager
from mboxmgr.runtimes.models import RuntimePhase


class FakeRuntimeManager:
    async def get(self, runtime_id: str, agent_id: str):
        if runtime_id != "rt-test" or agent_id != "ag-test":
            return None
        return SimpleNamespace(
            state=RuntimePhase.RUNNING,
            components={"agent": SimpleNamespace(port=53124)},
        )


def make_client() -> TestClient:
    app = FastAPI()
    app.include_router(agent_ui.router)
    app.dependency_overrides[get_runtime_manager] = FakeRuntimeManager
    return TestClient(app)


def trusted_headers() -> dict[str, str]:
    return {
        "X-Mbox-Agent-ID": "ag-test",
        "X-Mbox-Runtime-ID": "rt-test",
        "X-Agent-Slug": "customer-service",
        "X-Forwarded-Proto": "http",
        "X-Forwarded-Host": "worker.example.test",
        "X-Forwarded-Port": "39080",
    }


def test_session_cookie_and_request_context() -> None:
    with make_client() as client:
        headers = trusted_headers() | {
            "X-Auth-Token": "platform-token",
            "X-Agent-Auth-Method": "platform_user",
        }
        created = client.post("/internal/agent-ui/session", headers=headers)
        assert created.status_code == 200
        assert created.headers["Cache-Control"] == "no-store"
        session_name = "AGENT_UI_SESSION_ID_customer-service"
        flag_name = "AGENT_UI_SESSION_FLAG_customer-service"
        method_name = "AGENT_UI_AUTH_METHOD_customer-service"
        assert client.cookies.get(session_name) == "platform-token"
        assert client.cookies.get(flag_name) == "1"
        assert client.cookies.get(method_name) == "platform_user"
        assert "HttpOnly" in created.headers.get_list("set-cookie")[0]

        context = client.get("/internal/agent-ui/request-context", headers=trusted_headers())
        assert context.status_code == 204
        assert context.headers["X-Agent-Port"] == "53124"
        assert context.headers["X-Mbox-Effective-Authorization"] == "Bearer platform-token"
        assert context.headers["X-Mbox-Effective-Auth-Method"] == "platform_user"
        assert context.headers["X-Mbox-Session-Token"] == "platform-token"

        deleted = client.delete("/internal/agent-ui/session", headers=trusted_headers())
        assert deleted.status_code == 200
        assert client.cookies.get(session_name) is None
        assert client.cookies.get(flag_name) is None
        assert client.cookies.get(method_name) is None


def test_request_context_accepts_local_mock_without_gateway_headers(monkeypatch) -> None:
    settings = SimpleNamespace(
        agent_mock_enabled=True,
        agent_mock_id="ag-test",
        agent_mock_runtime_id="rt-test",
    )
    monkeypatch.setattr(agent_ui, "get_settings", lambda: settings)
    headers = {"X-Mbox-Agent-ID": "ag-test", "X-Mbox-Runtime-ID": "rt-test"}

    with make_client() as client:
        context = client.get("/internal/agent-ui/request-context", headers=headers)
        assert context.status_code == 204
        assert context.headers["X-Agent-Port"] == "53124"

        incomplete = client.get(
            "/internal/agent-ui/request-context", headers=headers | {"X-Agent-Slug": "ag-test"}
        )
        assert incomplete.status_code == 400

        session = client.post("/internal/agent-ui/session", headers=headers)
        assert session.status_code == 400

        settings.agent_mock_enabled = False
        disabled = client.get("/internal/agent-ui/request-context", headers=headers)
        assert disabled.status_code == 400


def test_request_context_preserves_explicit_authorization() -> None:
    with make_client() as client:
        context = client.get(
            "/internal/agent-ui/request-context",
            headers=trusted_headers() | {"Authorization": "Bearer explicit-token"},
        )
        assert context.status_code == 204
        assert context.headers["X-Mbox-Effective-Authorization"] == "Bearer explicit-token"
        assert "X-Mbox-Effective-Auth-Method" not in context.headers


def test_oauth2_session_cookie_and_request_context() -> None:
    with make_client() as client:
        created = client.post(
            "/internal/agent-ui/session",
            headers=trusted_headers()
            | {
                "X-Auth-Token": "oauth-session-token",
                "X-Agent-Auth-Method": "oauth2",
            },
        )
        assert created.status_code == 200
        assert (
            client.cookies.get("AGENT_UI_SESSION_ID_customer-service")
            == "oauth-session-token"
        )
        assert (
            client.cookies.get("AGENT_UI_AUTH_METHOD_customer-service")
            == "oauth2"
        )

        context = client.get("/internal/agent-ui/request-context", headers=trusted_headers())
        assert context.status_code == 204
        assert context.headers["X-Mbox-Effective-Authorization"] == (
            "Bearer oauth-session-token"
        )
        assert context.headers["X-Mbox-Effective-Auth-Method"] == "oauth2"
        assert context.headers["X-Mbox-Session-Token"] == "oauth-session-token"
        assert context.headers["X-Mbox-Session-Auth-Method"] == "oauth2"


def test_session_rejects_untrusted_public_context_and_auth_method() -> None:
    with make_client() as client:
        missing = client.post(
            "/internal/agent-ui/session",
            headers={
                "X-Mbox-Agent-ID": "ag-test",
                "X-Mbox-Runtime-ID": "rt-test",
                "X-Agent-Slug": "customer-service",
                "X-Auth-Token": "token",
                "X-Agent-Auth-Method": "api_key",
            },
        )
        assert missing.status_code == 400

        invalid = client.post(
            "/internal/agent-ui/session",
            headers=trusted_headers()
            | {"X-Auth-Token": "token", "X-Agent-Auth-Method": "feishu"},
        )
        assert invalid.status_code == 400


def test_https_session_cookie_is_secure() -> None:
    with make_client() as client:
        response = client.post(
            "/internal/agent-ui/session",
            headers=trusted_headers()
            | {
                "X-Forwarded-Proto": "https",
                "X-Forwarded-Port": "39443",
                "X-Auth-Token": "token",
                "X-Agent-Auth-Method": "api_key",
            },
        )
        assert response.status_code == 200
        assert all("Secure" in cookie for cookie in response.headers.get_list("set-cookie"))
