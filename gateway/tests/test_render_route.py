from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]


class RenderRouteTest(unittest.TestCase):
    def test_lifecycle_route_is_not_shipped(self) -> None:
        self.assertFalse((PROJECT_DIR / "config/routes/agent-lifecycle.json").exists())
        values = (PROJECT_DIR / "deploy/mboxgw/values.yaml").read_text(encoding="utf-8")
        self.assertNotIn("MBOX_LIFECYCLE_ADMIN_TOKEN", values)
        self.assertNotIn("mboxgw-lifecycle-credentials", values)
        for path in ("= /internal", "^~ /internal/", "= /v1/agents", "^~ /v1/agents/"):
            self.assertIn("location " + path + " { return 404; }", values)

    def test_renders_all_traffic_dimensions(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                str(PROJECT_DIR / "scripts" / "render-route.py"),
                str(PROJECT_DIR / "config" / "routes" / "agent-business.json"),
                str(PROJECT_DIR / "config" / "traffic-policy.json"),
                "--counter-group",
                "render-test",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        route = json.loads(result.stdout)
        self.assertIn("/agents/:agent_identifier", route["uris"])
        self.assertIn("/agents/:agent_identifier/", route["uris"])
        self.assertIn("/agents/:agent_identifier/*", route["uris"])
        self.assertIn("/api/*", route["uris"])
        self.assertIn("/basal/session", route["uris"])
        self.assertIn("/apps/*", route["uris"])
        self.assertEqual(route["name"], "mbox-agent-business")
        self.assertIn("GET", route["methods"])
        self.assertIn("HEAD", route["methods"])
        self.assertIn("OPTIONS", route["methods"])
        self.assertIn("POST", route["methods"])
        plugins = route["plugins"]
        self.assertEqual(route["upstream"]["retries"], 0)
        self.assertGreater(route["upstream"]["timeout"]["read"], 30)
        self.assertEqual(plugins["limit-req"]["key"], "remote_addr")
        self.assertEqual(
            [rule["key"] for rule in plugins["limit-count"]["rules"]],
            ["$uri", "$server_addr"],
        )
        self.assertEqual(
            [rule["key"] for rule in plugins["limit-conn"]["rules"]],
            ["$remote_addr", "$uri", "$server_addr"],
        )
        self.assertEqual(plugins["limit-req"]["rejected_code"], 429)
        self.assertEqual(plugins["limit-count"]["group"], "render-test")
        self.assertEqual(
            plugins["proxy-rewrite"]["headers"]["set"]["X-Mbox-Gateway-Token"],
            "$mbox_dispatcher_token",
        )
        self.assertEqual(
            plugins["proxy-rewrite"]["headers"]["set"]["X-Forwarded-Proto"],
            "$mbox_public_proto",
        )
        self.assertEqual(
            plugins["proxy-rewrite"]["headers"]["set"]["X-Forwarded-Host"],
            "$mbox_public_host",
        )
        self.assertEqual(
            plugins["proxy-rewrite"]["headers"]["set"]["X-Forwarded-Port"],
            "$mbox_public_port",
        )
        self.assertEqual(
            plugins["proxy-rewrite"]["headers"]["set"]["X-Mbox-Public-Port"],
            "$mbox_public_port",
        )
        self.assertNotIn(
            "X-Mbox-Route-ID",
            plugins["proxy-rewrite"]["headers"].get("remove", []),
        )
        self.assertIn(
            "X-Mbox-Internal-Identity",
            plugins["proxy-rewrite"]["headers"]["remove"],
        )
        self.assertIn(
            "X-Mbox-Public-Base",
            plugins["proxy-rewrite"]["headers"]["remove"],
        )


    def test_mock_upstream_does_not_change_the_default_platform_route(self) -> None:
        command = [
            sys.executable,
            str(PROJECT_DIR / "scripts/render-route.py"),
            str(PROJECT_DIR / "config/routes/agent-business.json"),
            str(PROJECT_DIR / "config/traffic-policy.json"),
        ]
        upstream = "mock-dispatcher.mboxgateway-test.svc.cluster.local:80"
        override = subprocess.run([*command, "--upstream", upstream], capture_output=True, check=True)
        self.assertEqual(json.loads(override.stdout)["upstream"]["nodes"], {upstream: 1})
        default = subprocess.run(command, capture_output=True, check=True)
        self.assertEqual(json.loads(default.stdout)["upstream"]["nodes"], {
            "mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local:80": 1
        })
        invalid = subprocess.run([*command, "--upstream", "http://not-an-endpoint"], capture_output=True)
        self.assertEqual(invalid.returncode, 1)


if __name__ == "__main__":
    unittest.main()
