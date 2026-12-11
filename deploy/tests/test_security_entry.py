import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
from unittest.mock import patch
import subprocess
import shutil
import sys
import tempfile
import unittest

import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'security/internal'))
import security_entry as entry
from etcd_security import settings


class EntryTest(unittest.TestCase):
    def test_init_uses_secure_target_and_auto_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            config, raw = self.config(tmp)
            calls=[]
            with contextlib.redirect_stdout(io.StringIO()):
                entry.execute('prepare-deploy',config,
                              runner=lambda cmd,env,**kw:calls.append(cmd))
            self.assertIn('--auto',calls[-1])
            self.assertNotIn('--apply',calls[-1])
            raw['gateway_etcd']['security']['mode']='prepare'
            config.write_text(yaml.safe_dump(raw))
            with self.assertRaises(ValueError):
                entry.execute('prepare-deploy',config,runner=lambda *a,**k:self.fail('must not execute'))

    def test_one_credentials_directory_controls_all_material_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            for gateway in (False, True):
                config, raw = self.config(tmp, gateway)
                section = raw['mboxPreparation'] if gateway else raw['gateway_etcd']['preparation']
                for value, expected in [('private/security', ROOT/'private/security'),
                                        (str(Path(tmp)/'custom'), Path(tmp)/'custom')]:
                    section['credentials_dir'] = value
                    config.write_text(yaml.safe_dump(raw))
                    cfg = entry.profile(config, gateway)
                    self.assertEqual(Path(cfg['state_dir']), expected)
                    self.assertEqual(Path(cfg['trust_bundle']), expected/'apisix-trusted-ca.crt')

    def test_paths_default_to_one_repository_directory_without_preparation(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp)/'dev.yaml'
            config.write_text(yaml.safe_dump({'cluster': {'context':'isolated'},
                              'gateway_etcd': {'security': {'mode':'secure'}}}))
            cfg = entry.profile(config)
            self.assertEqual(Path(cfg['state_dir']), ROOT/'deploy/config/security')
            self.assertEqual(Path(cfg['trust_bundle']), ROOT/'deploy/config/security/apisix-trusted-ca.crt')

    def test_reset_routes_to_explicit_reset_and_requires_secure_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            config, raw = self.config(tmp)
            calls=[]
            with contextlib.redirect_stdout(io.StringIO()):
                entry.execute('prepare-deploy', config, reset=True,
                              runner=lambda cmd, env, **kw: calls.append(cmd))
            self.assertIn('--reset-ca', calls[-1])
            self.assertNotIn('--apply', calls[-1])
            raw['gateway_etcd']['security']['mode']='prepare'
            config.write_text(yaml.safe_dump(raw))
            with self.assertRaises(ValueError):
                entry.execute('prepare-deploy', config, reset=True, runner=lambda *a,**k: self.fail('must not execute'))

    def test_renew_routes_to_explicit_renewal_not_prepare_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            config, _ = self.config(tmp)
            calls = []
            def runner(command, env, **kwargs):
                calls.append(command)
                return ''
            with contextlib.redirect_stdout(io.StringIO()):
                entry.execute('prepare-deploy', config, renew=True, runner=runner)
            self.assertIn('--renew', calls[-1])
            self.assertNotIn('--apply', calls[-1])
            self.assertNotIn('--check', calls[-1])

    def config(self, directory, gateway=False):
        path = Path(directory)/'environment.yaml'
        prep = {'context': 'isolated',
                'namespace': 'custom-gateway', 'release': 'custom-release'}
        raw = {'mboxSecurity': {'mode': 'secure'}, 'mboxPreparation': prep} if gateway else {
            'cluster': {'context': 'isolated'}, 'gateway_etcd': {'security': {'mode': 'secure'}, 'preparation': prep}}
        path.write_text(yaml.safe_dump(raw), encoding='utf-8')
        return path, raw

    def test_minimal_security_uses_existing_defaults(self):
        old = yaml.safe_load((ROOT/'security/internal/security.example.yaml').read_text())
        self.assertEqual(settings({'mode': 'secure'}), settings(old))

    def test_profile_paths_and_context_come_from_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, raw = self.config(tmp)
            raw['cluster']['context'] = '[[ config.actual_context ]]'
            raw['actual_context'] = 'target-context'
            path.write_text(yaml.safe_dump(raw), encoding='utf-8')
            cfg = entry.profile(path)
            self.assertEqual(cfg['context'], 'target-context')
            self.assertEqual(cfg['environment'], 'environment')
            self.assertEqual(Path(cfg['state_dir']), ROOT/'deploy/config/security')

    def test_prepare_flags_and_default_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, _ = self.config(tmp)
            for local, check, expected in ((False, False, '--auto'), (True, False, None), (False, True, '--check')):
                calls = []
                def runner(command, env, **kwargs):
                    calls.append(command)
                    return ''
                with contextlib.redirect_stdout(io.StringIO()):
                    entry.execute('prepare-deploy', path, local, check, runner)
                self.assertEqual(len(calls), 2)
                self.assertEqual(calls[0][0], 'bash')
                self.assertIn('--context', calls[1])
                self.assertEqual(calls[1][calls[1].index('--context')+1], 'isolated')
                self.assertEqual('--auto' in calls[1], expected == '--auto')
                self.assertEqual('--check' in calls[1], expected == '--check')

    def test_gateway_deploy_needs_no_local_key_or_trust_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, raw = self.config(tmp, gateway=True)
            path.write_text(yaml.safe_dump(raw))
            calls = []
            def runner(command, env, **kwargs):
                calls.append(command)
                security = yaml.safe_load(Path(env['MBOX_ETCD_SECURITY_CONFIG']).read_text())
                self.assertEqual(security['mode'], 'secure')
            with contextlib.redirect_stdout(io.StringIO()):
                entry.execute('deploy-gateway', path, runner=runner)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][2:5], ['isolated', 'custom-gateway', 'custom-release'])
            self.assertEqual(calls[0][-1], str(path.resolve()))

    def test_gateway_preparation_always_applies_post_renderer(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, _ = self.config(tmp, gateway=True)
            calls = []
            def runner(command, env, **kwargs):
                calls.append(command)
                if command[0] == 'helm':
                    return 'raw helm output'
                if command[1].endswith('helm-post-render.py'):
                    self.assertEqual(kwargs['input_text'], 'raw helm output')
                    self.assertTrue(Path(env['MBOX_ETCD_SECURITY_CONFIG']).exists())
                    return 'secure rendered output'
                self.assertEqual(Path(command[command.index('--manifest')+1]).read_text(), 'secure rendered output')
            with contextlib.redirect_stdout(io.StringIO()):
                entry.execute('prepare-gateway', path, local=True, runner=runner)
            self.assertEqual(len(calls), 3)
            self.assertEqual(calls[0][2], 'custom-release')
            self.assertEqual(calls[0][-2:], ['--set', 'apisix.etcd.preUpgradeJob.enabled=false'])

    def test_disabled_or_migration_config_is_not_deployed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, raw = self.config(tmp, gateway=True)
            for mode in ('disabled', 'prepare', 'tls'):
                raw['mboxSecurity']['mode'] = mode
                path.write_text(yaml.safe_dump(raw))
                with self.assertRaises(ValueError):
                    entry.execute('deploy-gateway', path, runner=lambda *a, **k: self.fail('must not deploy'))

    @unittest.skipUnless(os.environ.get('MBOX_TEST_ENTRY_E2E'), 'set MBOX_TEST_ENTRY_E2E=1 for local Bash/render/PKI pipeline')
    def test_real_deploy_prepare_and_check_pipeline(self):
        with tempfile.TemporaryDirectory(prefix='mbox-entry-') as tmp:
            p = Path(tmp)
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'existing trust')])
            now = dt.datetime.now(dt.timezone.utc)
            cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                    .serial_number(x509.random_serial_number()).not_valid_before(now-dt.timedelta(minutes=1))
                    .not_valid_after(now+dt.timedelta(days=1000)).add_extension(x509.BasicConstraints(ca=True, path_length=0), True)
                    .sign(key, hashes.SHA256()))
            workspace = p/'workspace'
            (workspace/'deploy').mkdir(parents=True)
            shutil.copy2(ROOT/'deploy/render.sh', workspace/'deploy/render.sh')
            shutil.copytree(ROOT/'deploy/templates', workspace/'deploy/templates')
            shutil.copytree(ROOT/'security', workspace/'security', ignore=shutil.ignore_patterns('__pycache__'))
            state = workspace/'deploy/config/security'
            state.mkdir(parents=True)
            (state/'apisix-trusted-ca.crt').write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            raw = yaml.safe_load((ROOT/'deploy/tests/fixtures/single.yaml').read_text(encoding='utf-8'))
            raw['gateway_etcd'].update(security={'mode': 'secure'})
            raw['gateway_etcd'].pop('preparation', None)
            config = p/'test-env.yaml'
            config.write_text(yaml.safe_dump(raw), encoding='utf-8')
            # Only local preparation; the underlying script never invokes kubectl.
            env = dict(os.environ, PYTHON_BIN=Path(sys.executable).as_posix())
            subprocess.run(['bash', str(workspace/'security/init-security.sh'), 'deploy', str(config), '--local'], env=env, cwd=ROOT, check=True)
            before = (state/'material.json').read_bytes()
            subprocess.run(['bash', str(workspace/'security/check-certs.sh'), 'deploy', str(config)], env=env, cwd=ROOT, check=True)
            self.assertEqual((state/'material.json').read_bytes(), before)
            self.assertEqual(json.loads(before)['identity']['environment'], 'test-env')
            self.assertIsNone(json.loads(before)['cluster_uid'])


if __name__ == '__main__':
    unittest.main()
