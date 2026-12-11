import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'security/internal'))
import trust_store
import security_entry


class GatewayImageRefreshTest(unittest.TestCase):
    old_image = {'requested_image': 'mboxgw:old', 'pinned_image': 'mboxgw@sha256:old'}
    next_image = {'requested_image': 'mboxgw:new', 'pinned_image': 'mboxgw@sha256:new'}
    identity = {'context': 'dev', 'cluster_uid': 'cluster-1', 'environment': 'site'}
    material = {'identity': {'context': 'dev', 'environment': 'site'}, 'cluster_uid': 'cluster-1'}
    certificate = b'-----BEGIN CERTIFICATE-----\nsame\n-----END CERTIFICATE-----'
    gateway = {'metadata': {'name': 'mboxgw', 'namespace': 'gateway-dev'}}

    def refresh(self, local_record, live_record, certificate=None, outcome='secure'):
        calls = []
        with tempfile.TemporaryDirectory() as path:
            state = Path(path)
            binding = state / 'trust-context.json'
            binding.write_text(json.dumps({**self.identity, **local_record}), encoding='utf-8')

            def call(context, command, body=None):
                self.assertEqual(context, 'dev')
                calls.append((command, body))
                if command[0] == 'replace':
                    return body
                return live_record

            with (
                patch.object(trust_store, 'targets', return_value=(None, self.gateway, None)),
                patch.object(trust_store, 'private_path'),
                patch.object(trust_store, 'certificates', side_effect=lambda value: value),
                patch('detect_security.detect', return_value=outcome),
                patch('detect_security.verify_secrets') as verify,
            ):
                try:
                    result = trust_store.refresh_gateway_image(
                        'manifest', self.material, self.certificate, state, call=call,
                        probe=lambda *_: (certificate or self.certificate, self.next_image),
                    )
                except ValueError as exc:
                    result = str(exc)
                if outcome == 'secure':
                    verify.assert_called_once_with(self.material, call)
                else:
                    verify.assert_not_called()
            return result, json.loads(binding.read_text(encoding='utf-8')), calls

    def configmap(self, data):
        return {'apiVersion': 'v1', 'kind': 'ConfigMap', 'data': data,
                'metadata': {'name': 'mboxgw-security-image', 'resourceVersion': '42'}}

    def test_refresh_replaces_only_pin_and_preserves_resource_version(self):
        result, record, calls = self.refresh(self.old_image, self.configmap(self.old_image))
        self.assertEqual(result, self.next_image['pinned_image'])
        self.assertEqual(record, {**self.identity, **self.next_image})
        self.assertEqual(calls[-1], (['replace', '-f', '-', '-o', 'json'], self.configmap(self.next_image)))

    def test_legacy_secure_deployment_can_create_initial_pin(self):
        result, record, calls = self.refresh({}, None)
        self.assertEqual(result, self.next_image['pinned_image'])
        self.assertEqual(record, {**self.identity, **self.next_image})
        self.assertEqual(calls[-1][0], ['create', '-f', '-', '-o', 'json'])
        self.assertEqual(calls[-1][1]['metadata']['namespace'], 'gateway-dev')
        self.assertEqual(calls[-1][1]['data'], self.next_image)

    def test_retry_recovers_local_record_after_configmap_update(self):
        result, record, calls = self.refresh(self.old_image, self.configmap(self.next_image))
        self.assertEqual(result, self.next_image['pinned_image'])
        self.assertEqual(record, {**self.identity, **self.next_image})
        self.assertEqual(len(calls), 1)

    def test_changed_trust_or_drift_leaves_pin_unchanged(self):
        for live, certificate, error in (
            (self.configmap(self.old_image), self.certificate.replace(b'same', b'different'), 'trust bundle differs'),
            (self.configmap({'pinned_image': 'foreign'}), None, 'differs from local trust records'),
            (None, None, 'cluster image pin is missing'),
        ):
            with self.subTest(error=error):
                result, record, calls = self.refresh(self.old_image, live, certificate)
                self.assertIn(error, result)
                self.assertEqual(record, {**self.identity, **self.old_image})
                self.assertEqual(len(calls), 1)

    def test_gateway_must_already_be_secure(self):
        result, record, calls = self.refresh(self.old_image, self.configmap(self.old_image), outcome='new')
        self.assertIn('existing secure etcd', result)
        self.assertEqual(record, {**self.identity, **self.old_image})
        self.assertEqual(calls, [])

    def test_entry_uses_refresh_rather_than_auto_migration(self):
        with tempfile.TemporaryDirectory() as path:
            config = Path(path) / 'test.yaml'
            config.write_text('cluster: {context: dev}\ngateway_etcd: {security: {mode: secure}}\n',
                              encoding='utf-8')
            calls = []
            security_entry.execute('prepare-deploy', config, refresh_image=True,
                                   runner=lambda cmd, env, **kwargs: calls.append(cmd))
            self.assertIn('--refresh-gateway-image', calls[-1])
            self.assertNotIn('--auto', calls[-1])
            self.assertNotIn('--apply', calls[-1])


if __name__ == '__main__':
    unittest.main()
