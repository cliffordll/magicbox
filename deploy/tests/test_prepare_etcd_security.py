import base64
import contextlib
import copy
import datetime as dt
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'security/internal'))
import prepare_etcd_security as prepare
import etcd_cluster
from etcd_security import apply


class PrepareTest(unittest.TestCase):
    def test_auto_secure_verifies_without_creating_or_updating_secrets(self):
        import detect_security
        import trust_store
        import upgrade_etcd_security
        with tempfile.TemporaryDirectory() as tmp:
            directory=Path(tmp).resolve()
            state=directory/'state';state.mkdir()
            prepare.save(state/'material.json', self.material)
            manifest=directory/'manifest.yaml';manifest.write_text(self.manifest,encoding='utf-8')
            args=['prepare','--auto','--manifest',str(manifest),'--context','isolated','--environment','test-env',
                  '--state-dir',str(state),'--trust-bundle',str(state/'apisix-trusted-ca.crt')]
            with patch.object(sys,'argv',args), patch.object(detect_security,'detect',return_value='secure'), \
                 patch.object(trust_store,'ensure_trust',return_value=self.trust), \
                 patch.object(detect_security,'verify_secrets') as verify, patch.object(prepare,'upload') as upload, \
                 patch.object(upgrade_etcd_security,'upgrade') as check, contextlib.redirect_stdout(io.StringIO()):
                prepare.main()
                verify.assert_called_once()
                upload.assert_not_called()
                check.assert_called_once()

    @classmethod
    def setUpClass(cls):
        source = (ROOT / 'deploy/render.sh').read_text(encoding='utf-8')
        code = source.split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        with tempfile.TemporaryDirectory() as output:
            with patch.object(sys, 'argv', ['render', str(ROOT / 'deploy/tests/fixtures/single.yaml'),
                         str(ROOT / 'deploy/templates'), output]), contextlib.redirect_stdout(io.StringIO()):
                exec(compile(code, 'render.sh', 'exec'), {'__name__': '__main__'})
            original = (Path(output) / 'mbox.yaml').read_text(encoding='utf-8')
        cls.original = original
        sec = yaml.safe_load((ROOT / 'security/internal/security.example.yaml').read_text())
        cls.manifest = apply(original, sec)
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'original-trust')])
        now = dt.datetime.now(dt.timezone.utc)
        cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                .serial_number(x509.random_serial_number()).not_valid_before(now-dt.timedelta(minutes=1))
                .not_valid_after(now+dt.timedelta(days=1000)).add_extension(x509.BasicConstraints(ca=True, path_length=0), True)
                .sign(key, hashes.SHA256()))
        cls.trust = cert.public_bytes(serialization.Encoding.PEM)
        cls.ident = prepare.identity(cls.manifest, 'test-env', 'isolated', cls.trust)
        cls.material = prepare.generate(cls.ident, cls.trust)

    def test_sans_and_ca_not_uploaded(self):
        prepare.validate(self.material, self.ident, self.trust)
        self.assertIn('127.0.0.1', self.ident['ips'])
        self.assertNotIn('0.0.0.0', self.ident['ips'])
        ns = self.ident['namespace']
        self.assertIn(f'mboxgw-etcd.{ns}.svc.cluster.local', self.ident['dns'])
        for index in range(self.ident['replicas']):
            self.assertIn(f'mboxgw-etcd-{index}.mboxgw-etcd-headless.{ns}.svc.cluster.local', self.ident['dns'])
        objects = prepare.secret_objects(self.material)
        self.assertEqual(len(objects), 5)
        self.assertNotIn(base64.b64encode(self.material['ca.key'].encode()).decode(), json.dumps(objects))
        self.assertTrue(self.material['apisix-ca-bundle.crt'].encode().startswith(self.trust))

    @unittest.skipUnless(os.environ.get('HELM') and os.environ.get('MBOX_TEST_CHART'), 'Helm fixture required')
    def test_actual_helm_namespace_release_and_custom_domain(self):
        result = subprocess.run([os.environ['HELM'], 'template', 'custom-release', os.environ['MBOX_TEST_CHART'],
            '-n', 'custom-gateway', '--set', 'apisix.etcd.clusterDomain=corp.internal'],
            capture_output=True, text=True, check=True)
        sec = yaml.safe_load((ROOT / 'security/internal/security.example.yaml').read_text())
        ident = prepare.identity(apply(result.stdout, sec), 'test-env', 'isolated', self.trust)
        self.assertEqual(ident['namespace'], 'custom-gateway')
        self.assertIn('custom-release-etcd.custom-gateway.svc.corp.internal', ident['dns'])
        for index in range(3):
            self.assertIn(f'custom-release-etcd-{index}.custom-release-etcd-headless.custom-gateway.svc.corp.internal', ident['dns'])
        self.assertFalse(any('.svc.cluster.local' in host for host in ident['dns']))

    def test_prepare_and_secure_stages_share_the_same_identity(self):
        docs = list(yaml.safe_load_all(self.manifest))
        cfg = next(d for d in docs if d['kind'] == 'ConfigMap' and 'security.yaml' in d.get('data', {}))
        sec = yaml.safe_load(cfg['data']['security.yaml'])
        sec['mode'] = 'prepare'
        cfg['data']['security.yaml'] = yaml.safe_dump(sec)
        self.assertEqual(prepare.identity(yaml.safe_dump_all(docs), 'test-env', 'isolated', self.trust), self.ident)

    def test_local_cli_reuses_material_and_refuses_other_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            (p/'manifest.yaml').write_text(self.manifest, encoding='utf-8')
            (p/'trust.crt').write_bytes(self.trust)
            args = ['prepare', '--manifest', str(p/'manifest.yaml'), '--trust-bundle', str(p/'trust.crt'),
                    '--environment', 'test-env', '--context', 'isolated', '--state-dir', str(p/'state')]
            # This exercises real POSIX permissions / Windows ACL restriction.
            for extra in ([], ['--check']):
                with patch.object(sys, 'argv', args+extra), contextlib.redirect_stdout(io.StringIO()):
                    prepare.main()
                data = (p/'state/material.json').read_bytes()
                if not extra:
                    original = data
                else:
                    self.assertEqual(data, original)
            changed = args.copy()
            changed[changed.index('test-env')] = 'another-env'
            with patch.object(sys, 'argv', changed), self.assertRaisesRegex(ValueError, 'changed'):
                prepare.main()
            self.assertEqual((p/'state/material.json').read_bytes(), original)
            if os.name != 'nt':
                self.assertEqual((p/'state/material.json').stat().st_mode & 0o777, 0o600)
                self.assertEqual((p/'state').stat().st_mode & 0o777, 0o700)

    def test_expiry_and_key_mismatch_fail_without_regeneration(self):
        with self.assertRaisesRegex(ValueError, 'expiry'):
            prepare.validate(self.material, self.ident, self.trust, min_days=400)
        broken = dict(self.material, **{'server.key': self.material['peer.key']})
        with self.assertRaisesRegex(ValueError, 'mismatch'):
            prepare.validate(broken, self.ident, self.trust)
        with self.assertRaisesRegex(ValueError, 'public certificates'):
            prepare.certificates(self.trust + self.material['ca.key'].encode())

    def fake_cluster(self, store, mutations, uid='cluster-one'):
        def call(context, args, body=None):
            self.assertEqual(context, 'isolated')
            if args[:3] == ['get', 'namespace', 'kube-system']:
                return {'metadata': {'uid': uid}}
            if args[:2] == ['get', 'namespace']:
                return {'metadata': {'name': self.ident['namespace']}}
            if 'get' in args:
                return copy.deepcopy(store.get(args[4]))
            self.assertEqual(args, ['create', '-f', '-', '-o', 'json'])
            mutations.append(copy.deepcopy(body))
            store[body['metadata']['name']] = copy.deepcopy(body)
            return copy.deepcopy(body)
        return call

    def test_secret_create_repeat_and_context_rebinding(self):
        store, mutations = {}, []
        material = copy.deepcopy(self.material)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'material.json'
            call = self.fake_cluster(store, mutations)
            self.assertEqual(prepare.upload(material, path, call), 5)
            self.assertEqual(prepare.upload(material, path, call), 0)
            self.assertEqual(len(mutations), 5)
            with self.assertRaisesRegex(ValueError, 'different cluster'):
                prepare.upload(material, path, self.fake_cluster(store, mutations, 'cluster-two'))
            self.assertEqual(len(mutations), 5)

    def test_check_all_existing_secrets_before_any_creation(self):
        last = prepare.secret_objects(self.material)[-1]
        last['data']['password'] = base64.b64encode(b'existing-password').decode()
        store, mutations = {last['metadata']['name']: last}, []
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, 'refusing overwrite'):
            prepare.upload(copy.deepcopy(self.material), Path(tmp)/'material.json', self.fake_cluster(store, mutations))
        self.assertEqual(mutations, [])

    def test_preflight_does_not_wait_for_new_statefulset(self):
        calls = []
        objects = {s['metadata']['name']: s for s in prepare.secret_objects(self.material)}
        docs = list(yaml.safe_load_all(self.manifest))
        image = next(c['image'] for d in docs if d and d['kind']=='Deployment'
                     for c in d['spec']['template']['spec']['containers'] if c['name']=='apisix')
        pinned = 'registry/gateway@sha256:' + 'a'*64
        def run(args, check=True):
            calls.append(args)
            if 'configmap' in args:
                return subprocess.CompletedProcess(args, 0, json.dumps({'data':{
                    'requested_image':image, 'pinned_image':pinned}}), '')
            if 'statefulset' in args:
                return subprocess.CompletedProcess(args, 0, '', '')
            return subprocess.CompletedProcess(args, 0, json.dumps(objects[args[args.index('secret')+1]]), '')
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'manifest.yaml'
            path.write_text(self.manifest, encoding='utf-8')
            with patch.object(etcd_cluster, 'run', side_effect=run), \
                 patch.object(sys, 'argv', ['check', 'preflight', '--manifest', str(path), '--context', 'isolated']), \
                 contextlib.redirect_stdout(io.StringIO()):
                etcd_cluster.main()
            self.assertIn(pinned,path.read_text(encoding='utf-8'))
        self.assertFalse(any('rollout' in args for args in calls))

    def test_new_trust_without_gateway_or_manual_bundle_and_old_material_reuse(self):
        import trust_store
        import new_environment
        calls = []
        binding = {'requested_image':'gateway:v1', 'pinned_image':'gateway@sha256:'+'a'*64}
        def call(ctx,args,body=None):
            calls.append((args,body))
            if 'kube-system' in args: return {'metadata':{'uid':'cluster-1'}}
            if 'configmap' in args: return None
            if args[0]=='create': return body
            self.fail(str(args))
        with tempfile.TemporaryDirectory() as tmp:
            state=Path(tmp)
            with patch.object(new_environment,'image_trust',return_value=(self.trust,binding)) as image:
                trust=trust_store.ensure_trust(state/'apisix-trusted-ca.crt',state,self.manifest,
                    self.ident['context'],self.ident['environment'],True,call=call,new=True)
            self.assertEqual(trust,self.trust)
            self.assertEqual(image.call_count,1)
            self.assertTrue((state/'trust-context.json').exists())
            self.assertEqual(sum(a[0]=='create' for a,_ in calls),1)
        # Existing material keeps exactly its previous trust/CA/passwords without image probing.
        with tempfile.TemporaryDirectory() as tmp:
            state=Path(tmp);prepare.save(state/'material.json',self.material)
            with patch.object(new_environment,'image_trust',side_effect=AssertionError('must not probe')):
                trust=trust_store.ensure_trust(state/'apisix-trusted-ca.crt',state,self.manifest,
                    self.ident['context'],self.ident['environment'],False)
            self.assertEqual(trust,self.trust)


if __name__ == '__main__':
    unittest.main()
