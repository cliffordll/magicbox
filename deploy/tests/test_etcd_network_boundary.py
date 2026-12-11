"""Render actual manifests and evaluate their ingress selectors (not a CNI test)."""
import contextlib
import io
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


def matches(selector, labels):
    return all(labels.get(k) == v for k, v in selector.get('matchLabels', {}).items())


def allowed(policies, namespace, labels, source_namespace, source_labels, port):
    selected = [p for p in policies if p['metadata']['namespace'] == namespace
                and matches(p['spec']['podSelector'], labels)]
    if not selected:
        return True
    for policy in selected:
        for rule in policy['spec'].get('ingress', []):
            if 'ports' in rule and not any(p['port'] == port for p in rule['ports']):
                continue
            if 'from' not in rule:
                return True
            for peer in rule['from']:
                if 'namespaceSelector' in peer:
                    same_namespace = matches(peer['namespaceSelector'],
                                             {'kubernetes.io/metadata.name': source_namespace})
                else:
                    same_namespace = namespace == source_namespace
                if same_namespace and matches(peer.get('podSelector', {}), source_labels):
                    return True
    return False


class EtcdNetworkBoundaryTest(unittest.TestCase):
    def check_boundary(self, docs):
        etcd = next(d for d in docs if d['kind'] == 'StatefulSet'
                    and 'etcd' in d['metadata']['name'])
        gateway = next(d for d in docs if d['kind'] == 'Deployment'
                       and d['spec']['template']['metadata']['labels'].get(
                           'app.kubernetes.io/name') == 'apisix')
        ns = etcd['metadata']['namespace']
        labels = etcd['spec']['template']['metadata']['labels']
        gw_labels = gateway['spec']['template']['metadata']['labels']
        policies = [d for d in docs if d['kind'] == 'NetworkPolicy'
                    and 'Ingress' in d['spec'].get('policyTypes', ['Ingress'])]
        for source_ns, source, port, expected in [
            (ns, gw_labels, 2379, True), (ns, gw_labels, 2380, False),
            (ns, labels, 2379, True), (ns, labels, 2380, True),
            (ns, {'app': 'developer'}, 2379, False),
            (ns, {'app': 'developer'}, 2380, False),
            ('untrusted', gw_labels, 2379, False),
            ('untrusted', labels, 2380, False),
        ]:
            with self.subTest(source_ns=source_ns, source=source, port=port):
                self.assertEqual(allowed(policies, ns, labels, source_ns, source, port), expected)

    def test_deploy_render(self):
        source = (ROOT / 'deploy/render.sh').read_text(encoding='utf-8')
        code = source.split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        for config in ('single.yaml', 'multi.yaml'):
            with self.subTest(config=config), tempfile.TemporaryDirectory() as output:
                args = ['render', str(ROOT / 'deploy/tests/fixtures' / config),
                        str(ROOT / 'deploy/templates'), output]
                with patch.object(sys, 'argv', args), contextlib.redirect_stdout(io.StringIO()):
                    exec(compile(code, 'render.sh', 'exec'), {'__name__': '__main__'})
                docs = [d for d in yaml.safe_load_all(
                    (Path(output) / 'mbox.yaml').read_text(encoding='utf-8')) if d]
                self.check_boundary(docs)

    def test_helm_render(self):
        helm = os.environ.get('HELM') or shutil.which('helm')
        chart = Path(os.environ.get('MBOX_TEST_CHART', ROOT / 'gateway/deploy/mboxgw'))
        if not helm or not (chart / 'charts').exists():
            self.skipTest('Helm and downloaded chart dependencies required')
        for values in (None, 'values-dev.yaml', 'values-production.example.yaml'):
            args = [helm, 'template', 'boundary-test', str(chart), '--namespace', 'custom-gateway']
            if values:
                args += ['-f', str(chart / values)]
            result = subprocess.run(args, capture_output=True, text=True, encoding='utf-8')
            self.assertEqual(result.returncode, 0, result.stderr)
            docs = [d for d in yaml.safe_load_all(result.stdout) if d]
            if values == 'values-production.example.yaml':
                self.assertFalse(any(d['kind'] == 'NetworkPolicy' and
                                     d['metadata']['name'].endswith('-etcd-ingress') for d in docs))
            else:
                self.check_boundary(docs)
        result = subprocess.run(args[:6] + ['--set', 'apisix.etcd.networkPolicy.enabled=true'],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('apisix.etcd.networkPolicy.enabled must be false', result.stderr)


if __name__ == '__main__':
    unittest.main()
