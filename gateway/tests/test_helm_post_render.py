from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "helm-post-render.py"


class HelmPostRenderTest(unittest.TestCase):
    def render(self, seconds: str) -> subprocess.CompletedProcess[str]:
        manifest = f"""apiVersion: apps/v1
kind: Deployment
metadata:
  name: mboxgw
spec:
  template:
    metadata:
      annotations:
        gateway.mbox.local/termination-grace-period-seconds: \"{seconds}\"
    spec:
      containers:
        - name: apisix
"""
        return subprocess.run(
            [sys.executable, str(SCRIPT)],
            input=manifest,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_adds_termination_grace_period(self) -> None:
        result = self.render("300")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("terminationGracePeriodSeconds: 300", result.stdout)

    def test_rejects_grace_period_shorter_than_drain_window(self) -> None:
        result = self.render("271")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("termination grace must cover", result.stderr)


if __name__ == "__main__":
    unittest.main()
