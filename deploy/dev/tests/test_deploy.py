import contextlib
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from deploy.dev import deploy


class DeployTests(unittest.TestCase):
    def profile(self, settings):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "profile.yaml"
            config.write_text(settings, encoding="utf-8")
            return deploy.load_profile(config)

    def test_rejects_shared_namespace_and_invalid_replicas(self):
        with self.assertRaisesRegex(ValueError, "distinct"):
            self.profile("cluster: {namespaces: {platform: same, gateway: same}}")
        with self.assertRaisesRegex(ValueError, "min_replicas"):
            self.profile("worker: {min_replicas: 3, max_replicas: 2}")

    def test_viewer_profile_omits_lifecycle_and_worker_writes(self):
        namespaces, images, port, _, _, management, _ = self.profile("monitor: {management: false}")
        resources = deploy.monitor_manifests(namespaces, images, port, management)
        deployment = deploy.find(resources, "Deployment", "mboxmonitor")
        env = {item["name"] for item in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertIn("MBOX_MONITOR_VIEWER_PASSWORD", env)
        self.assertNotIn("MBOX_MONITOR_OPERATOR_PASSWORD", env)
        self.assertNotIn("MBOX_MONITOR_PLATFORM_LIFECYCLE_TOKEN", env)
        role = deploy.find(resources, "Role", "mboxmonitor-worker")
        self.assertFalse(any("delete" in rule["verbs"] for rule in role["rules"]))

    def test_existing_credentials_are_reused(self):
        saved = {"data": {"admin": "b3JpZ2luYWw="}}
        with patch.object(deploy, "run", return_value=json.dumps(saved)) as command:
            actual = deploy.get_or_create_secret(["kubectl"], "test", "credentials", {"admin": "new"})
        self.assertEqual(actual, {"admin": "original"})
        self.assertEqual(command.call_count, 1)
        self.assertIn("get", command.call_args.args[0])

    def test_install_uses_target_context_and_server_side_crd_apply(self):
        config = self.profile("cluster: {context: kind-mbox}")
        secrets = {}
        commands = []

        def run(args, **kwargs):
            commands.append(([str(value) for value in args], kwargs))

        def get_secret(kube, namespace, name, proposed):
            return copy.deepcopy(secrets.setdefault((namespace, name), proposed))

        with tempfile.TemporaryDirectory() as directory:
            parent = Path(directory)
            with (
                patch.object(deploy, "run", side_effect=run),
                patch.object(deploy, "get_or_create_secret", side_effect=get_secret),
                patch.object(deploy, "admin_tunnel", return_value=contextlib.nullcontext("http://127.0.0.1:9001")),
            ):
                deploy.install(parent, config, parent / "mboxgw", parent / "values.yaml", "dispatcher:80",
                               "kind-mbox", 90)
        platform = next(args for args, _ in commands if args[-1].endswith("10-platform.yaml"))
        self.assertIn("--server-side", platform)
        self.assertIn("--context", platform)
        wait = next(i for i, (args, _) in enumerate(commands) if "crd/workerpools.platform.mbox.local" in args)
        apply_workers = next(i for i, (args, _) in enumerate(commands) if args[-1].endswith("20-workers.yaml"))
        self.assertLess(wait, apply_workers)
        helm = next(args for args, _ in commands if "upgrade" in args)
        self.assertIn("--kube-context", helm)
        env = next(kwargs["env"] for args, kwargs in commands if args[-1].endswith("sync-routes.sh"))
        self.assertEqual(env["DISPATCHER_UPSTREAM"], "dispatcher:80")
        self.assertEqual(env["APISIX_ADMIN_KEY"], secrets[("mboxgateway-system", deploy.ADMIN_SECRET)]["admin"])
        self.assertEqual(secrets[("mboxmonitor-system", deploy.LIFECYCLE_SECRET)],
                         secrets[("mboxplatform-system", deploy.LIFECYCLE_SECRET)])


if __name__ == "__main__":
    unittest.main()
