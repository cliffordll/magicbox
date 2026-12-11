import copy
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization

import test_prepare_etcd_security as fixture
import prepare_etcd_security as prepare
import renew_etcd_security as renewal


class RenewalTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.PrepareTest.setUpClass()
        cls.ident, cls.trust = fixture.PrepareTest.ident, fixture.PrepareTest.trust
        cls.old = copy.deepcopy(fixture.PrepareTest.material)
        cls.old['cluster_uid'] = 'cluster-1'
        cls.new = renewal.issue(cls.old, cls.ident, cls.trust, 365)

    def test_only_leaf_material_changes(self):
        changed = {k for k in self.old if self.old[k] != self.new[k]}
        self.assertEqual(changed, {'server.crt', 'server.key', 'peer.crt', 'peer.key'})
        prepare.validate(self.new, self.ident, self.trust)
        with self.assertRaisesRegex(ValueError, 'CA validity'):
            renewal.issue(self.old, self.ident, self.trust, 4000)

    def test_expired_leaf_can_be_issued_but_expired_ca_is_rejected(self):
        now = dt.datetime.now(dt.timezone.utc)
        old = copy.deepcopy(self.old)
        key = serialization.load_pem_private_key(old['ca.key'].encode(), password=None)
        def expired(pem):
            cert = x509.load_pem_x509_certificate(pem.encode())
            builder = (x509.CertificateBuilder().subject_name(cert.subject).issuer_name(cert.issuer)
                       .public_key(cert.public_key()).serial_number(x509.random_serial_number())
                       .not_valid_before(now - dt.timedelta(days=400)).not_valid_after(now - dt.timedelta(days=1)))
            for ext in cert.extensions:
                builder = builder.add_extension(ext.value, ext.critical)
            return builder.sign(key, hashes.SHA256()).public_bytes(prepare.PEM).decode()
        for role in ('server', 'peer'):
            old[role + '.crt'] = expired(old[role + '.crt'])
        prepare.validate(renewal.issue(old, self.ident, self.trust, 365), self.ident, self.trust)
        old['ca.crt'] = expired(old['ca.crt'])
        with self.assertRaisesRegex(ValueError, 'expiry'):
            renewal.issue(old, self.ident, self.trust, 365)

    def fake(self):
        secrets = {s['metadata']['name']: dict(copy.deepcopy(s), metadata=dict(s['metadata'], resourceVersion='1'))
                   for s in prepare.secret_objects(self.old)}
        events, generation = [], {}
        def call(ctx, args, body=None):
            if args[:3] == ['get', 'namespace', 'kube-system']:
                return {'metadata': {'uid': 'cluster-1'}}
            if 'statefulset' in args:
                return {'metadata': {'name': self.ident['statefulset'], 'generation': 2, 'uid': 'sts-1', 'annotations': {'gateway.mbox.local/etcd-security-mode': 'secure'}},
                        'status': {'observedGeneration': 2, 'currentRevision': 'old', 'updateRevision': 'new'},
                        'spec': {'replicas': self.ident['replicas'], 'updateStrategy': {'type': 'OnDelete'},
                                 'template': {'spec': {'volumes': [{'secret': {'secretName': self.ident['security'][k]}}
                                     for k in ('server_tls_secret', 'peer_tls_secret')]}}}}
            if 'secret' in args:
                return copy.deepcopy(secrets[args[args.index('secret') + 1]])
            if args[0] == 'replace':
                name = body['metadata']['name']
                self.assertEqual(body['metadata']['resourceVersion'], secrets[name]['metadata']['resourceVersion'])
                secrets[name] = copy.deepcopy(body)
                events.append('replace')
                return copy.deepcopy(body)
            if 'pod' in args:
                pod = args[args.index('pod') + 1]
                if 'delete' in args:
                    events.append('delete')
                    generation[pod] = generation.get(pod, 0) + 1
                    return {}
                return {'metadata': {'name': pod, 'labels': {'controller-revision-hash': 'new'},
                                     'uid': pod + str(generation.get(pod, 0)),
                                     'ownerReferences': [{'uid': 'sts-1', 'controller': True}]},
                        'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
            self.fail(str(args))
        return call, secrets, events

    def test_partial_secret_update_resumes_same_certificates(self):
        call, secrets, events = self.fake()
        count = 0
        def fail_second(ctx, args, body=None):
            nonlocal count
            if args[0] == 'replace':
                count += 1
                if count == 2:
                    raise RuntimeError('simulated API interruption')
            return call(ctx, args, body)
        with tempfile.TemporaryDirectory() as tmp, patch.object(renewal, 'issue', return_value=self.new):
            path = Path(tmp) / 'material.json'
            prepare.save(path, self.old)
            with self.assertRaisesRegex(RuntimeError, 'interruption'):
                renewal.renew(self.old, self.ident, self.trust, path, call=fail_second, verify=lambda *a: None)
            self.assertTrue((path.parent / 'renewal.json').exists())
            self.assertNotIn('delete', events)
            renewal.renew(self.old, self.ident, self.trust, path, call=call, verify=lambda *a: events.append('verify'))
            self.assertEqual(events.count('replace'), 2)
            self.assertEqual(events.count('delete'), self.ident['replicas'])
            self.assertEqual(json.loads(path.read_text()), self.new)
            self.assertFalse((path.parent / 'renewal.json').exists())
            self.assertEqual(json.loads((path.parent / 'renewal-backup.json').read_text()), self.old)

    def test_secret_mismatch_causes_no_mutation(self):
        call, secrets, events = self.fake()
        secrets[self.ident['security']['apisix_secret']]['data'] = {'password': 'different'}
        with tempfile.TemporaryDirectory() as tmp, patch.object(renewal, 'issue', return_value=self.new):
            with self.assertRaisesRegex(ValueError, 'Secret differs'):
                renewal.renew(self.old, self.ident, self.trust, Path(tmp)/'material.json', call=call)
        self.assertEqual(events, [])

    def test_health_failure_stops_before_delete(self):
        call, secrets, events = self.fake()
        def unhealthy(*args):
            raise RuntimeError('no quorum')
        with tempfile.TemporaryDirectory() as tmp, patch.object(renewal, 'issue', return_value=self.new):
            path = Path(tmp)/'material.json'
            prepare.save(path, self.old)
            with self.assertRaisesRegex(RuntimeError, 'no quorum'):
                renewal.renew(self.old, self.ident, self.trust, path, call=call, verify=unhealthy)
            self.assertNotIn('delete', events)
            self.assertTrue((path.parent/'renewal.json').exists())


if __name__ == '__main__':
    unittest.main()
