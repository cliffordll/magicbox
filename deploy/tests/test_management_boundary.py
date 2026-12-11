import contextlib
import io
import itertools
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]


class ManagementBoundaryTest(unittest.TestCase):
    def test_rendered_boundary_and_namespace_local_secret(self):
        source = (ROOT / 'deploy/render.sh').read_text(encoding='utf-8')
        code = source.split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        with tempfile.TemporaryDirectory() as output:
            args = ['render', str(ROOT / 'deploy/tests/fixtures/single.yaml'),
                    str(ROOT / 'deploy/templates'), output]
            with patch.object(sys, 'argv', args), contextlib.redirect_stdout(io.StringIO()):
                exec(compile(code, 'render.sh', 'exec'), {'__name__': '__main__'})
            docs = [d for d in yaml.safe_load_all(
                (Path(output) / 'mbox.yaml').read_text(encoding='utf-8')) if d]
        resources = {(d['kind'], d['metadata']['name']): d for d in docs}
        gateway = resources['ConfigMap', 'mboxgw']['data']['config.yaml']
        self.assertNotIn('mbox_lifecycle_token', gateway)
        self.assertNotIn('MBOX_LIFECYCLE_ADMIN_TOKEN', gateway)
        for path in ('= /internal', '^~ /internal/', '= /v1/agents', '^~ /v1/agents/'):
            self.assertIn('location ' + path + ' { return 404; }', gateway)
        self.assertNotIn(('Secret', 'mboxgw-lifecycle-credentials'), resources)
        ui = resources['Deployment', 'mboxmonitor']
        secret = resources['Secret', 'mboxmonitor-lifecycle-credentials']
        self.assertEqual(ui['metadata']['namespace'], secret['metadata']['namespace'])
        env = {v['name']: v for v in ui['spec']['template']['spec']['containers'][0]['env']}
        self.assertNotIn('MBOX_MONITOR_GATEWAY_LIFECYCLE_URL', env)
        self.assertIn(':18082', env['MBOX_MONITOR_PLATFORM_LIFECYCLE_URL']['value'])
        self.assertEqual(env['MBOX_MONITOR_PLATFORM_LIFECYCLE_TOKEN']['valueFrom']['secretKeyRef']['name'],
                         secret['metadata']['name'])
        self.assertEqual(resources['Service', 'mboxmonitor']['spec']['type'], 'ClusterIP')
        self.assertEqual(resources['NetworkPolicy', 'mboxmonitor-management-ingress']['spec']['ingress'], [])

    def test_sync_removes_old_route_repeatedly_and_fails_on_delete_errors(self):
        bash = shutil.which('bash')
        if not bash:
            self.skipTest('bash required')
        for status, sync_script in itertools.product(
                ('200', '404', '403'),
                ('deploy/scripts/sync-routes.sh', 'gateway/scripts/sync-routes.sh')):
            with self.subTest(status=status, script=sync_script), tempfile.TemporaryDirectory() as temp:
                log = Path(temp) / 'calls'
                env = dict(os.environ, APISIX_ADMIN_KEY='test-key', DELETE_STATUS=status,
                           CALL_LOG=log.as_posix(), PYTHON_BIN=Path(sys.executable).as_posix())
                script = '''curl() {
  printf '%s\n' "$*" >> "$CALL_LOG"
  case " $* " in *" DELETE "*) printf '%s' "$DELETE_STATUS";; esac
}
export -f curl
bash deploy/scripts/sync-routes.sh
'''
                script = script.replace('bash deploy/scripts/sync-routes.sh', 'bash ' + sync_script)
                result = subprocess.run([bash, '-c', script], cwd=ROOT, env=env,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, status != '403', result.stderr)
                calls = log.read_text()
                self.assertIn('/routes/mbox-agent-lifecycle', calls)
                self.assertNotIn('agent-lifecycle.json', calls)
                if status == '403':
                    self.assertNotIn('--request PUT', calls)
                else:
                    self.assertIn('/routes/mbox-agent-business', calls)


if __name__ == '__main__':
    unittest.main()
