import contextlib
import json
import datetime
import io
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'security/internal'))
from etcd_auth import AuthError, Client, b64, bootstrap
from etcd_security import apply, settings
import etcd_cluster


class SecurityRenderTest(unittest.TestCase):
    @unittest.skipUnless(os.environ.get('HELM') and os.environ.get('MBOX_TEST_CHART'), 'Helm fixture required')
    def test_helm_secure_render(self):
        chart = Path(os.environ['MBOX_TEST_CHART'])
        sec = yaml.safe_load((ROOT / 'security/internal/security.example.yaml').read_text())
        for values in (None, 'values-dev.yaml', 'values-production.example.yaml'):
            command = [os.environ['HELM'], 'template', 'mboxgw', str(chart), '-n', 'custom-gateway', '--is-upgrade']
            if values:
                command += ['-f', str(chart / values)]
            enabled = subprocess.run(command + ['--set', 'apisix.etcd.preUpgradeJob.enabled=true'],
                                     capture_output=True, text=True, check=True).stdout
            enabled_docs = [d for d in yaml.safe_load_all(enabled) if d]
            self.assertEqual(any(d['kind'] == 'Job' and
                                 'pre-upgrade' in d['metadata'].get('annotations', {}).get('helm.sh/hook', '')
                                 for d in enabled_docs),
                             any(d['kind'] == 'StatefulSet' for d in enabled_docs))
            command += ['--set', 'apisix.etcd.preUpgradeJob.enabled=false']
            original = subprocess.run(command, capture_output=True, text=True, check=True).stdout
            self.assertFalse(any(d and d['kind'] == 'Job' and
                                 'pre-upgrade' in d['metadata'].get('annotations', {}).get('helm.sh/hook', '')
                                 for d in yaml.safe_load_all(original)))
            for mode in ('prepare', 'tls', 'secure'):
                docs = list(yaml.safe_load_all(apply(original, dict(sec, mode=mode))))
                self.assertFalse(any(d['kind'] == 'Job' and d['metadata']['name'].endswith('-pre-upgrade') for d in docs))
                if mode != 'secure':
                    continue
                gw = next(d for d in docs if d['kind'] == 'Deployment' and d['metadata']['name'] == 'mboxgw')
                self.assertNotIn(sec['root_secret'], yaml.safe_dump(gw))
                self.assertIn(sec['apisix_secret'], yaml.safe_dump(gw))
                self.assertNotIn('APISIX_ETCD_PASSWORD', yaml.safe_dump(gw))
                cm = next(d for d in docs if d['kind'] == 'ConfigMap' and d['metadata']['name'] == 'mboxgw')
                cfg = yaml.safe_load(cm['data']['config.yaml'])
                self.assertEqual(cfg['deployment']['etcd']['user'], sec['user'])
                self.assertEqual(cfg['apisix']['ssl']['ssl_trusted_certificate'], '/mbox-etcd/ca/apisix-ca-bundle.crt')
                for sts in (d for d in docs if d['kind'] == 'StatefulSet'):
                    env = {e['name']: e for e in sts['spec']['template']['spec']['containers'][0]['env']}
                    self.assertEqual(env['ETCD_CLIENT_CERT_AUTH']['value'], 'false')
                    self.assertEqual(env['ETCD_PEER_CLIENT_CERT_AUTH']['value'], 'true')
                    self.assertEqual(env['ETCD_ROOT_PASSWORD']['valueFrom']['secretKeyRef']['name'], sec['root_secret'])

    def test_deploy_stages_and_no_root_in_gateway(self):
        source = (ROOT / 'deploy/render.sh').read_text(encoding='utf-8')
        code = source.split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        with tempfile.TemporaryDirectory() as output:
            args = ['render', str(ROOT / 'deploy/tests/fixtures/single.yaml'),
                    str(ROOT / 'deploy/templates'), output]
            with patch.object(sys, 'argv', args), contextlib.redirect_stdout(io.StringIO()):
                exec(compile(code, 'render.sh', 'exec'), {'__name__': '__main__'})
            original = (Path(output) / 'mbox.yaml').read_text(encoding='utf-8')
        sec = yaml.safe_load((ROOT / 'security/internal/security.example.yaml').read_text())
        for mode in ('prepare', 'tls', 'secure'):
            docs = list(yaml.safe_load_all(apply(original, dict(sec, mode=mode))))
            sts = next(d for d in docs if d['kind'] == 'StatefulSet' and d['metadata']['name'] == 'mboxgw-etcd')
            c = sts['spec']['template']['spec']['containers'][0]
            self.assertIn('--client-cert-auth=false', c['args'])
            self.assertIn('--peer-client-cert-auth=true', c['args'])
            self.assertFalse(any(a.startswith('--trusted-ca-file=') for a in c['args']))
            self.assertEqual(sts['spec']['updateStrategy']['type'], 'OnDelete')
            self.assertEqual(c['readinessProbe']['httpGet']['port'], 2381)
            self.assertFalse(any(port['port'] == 2381 for d in docs if d['kind'] == 'Service'
                                 for port in d['spec'].get('ports', [])))
            etcd_policy = next(d for d in docs if d['kind'] == 'NetworkPolicy' and
                               d['metadata']['name'] == 'mboxgw-etcd-ingress')
            self.assertFalse(any(port['port'] == 2381 for rule in etcd_policy['spec']['ingress']
                                 for port in rule.get('ports', [])))
            self.assertIn('--listen-client-urls=' + ('http' if mode == 'prepare' else 'https') + '://0.0.0.0:2379', c['args'])
            gateway = next(d for d in docs if d['kind'] == 'Deployment' and d['metadata']['name'] == 'mboxgw')
            self.assertNotIn(sec['root_secret'], yaml.safe_dump(gateway))
            if mode == 'secure':
                self.assertIn(sec['apisix_secret'], yaml.safe_dump(gateway))
                cfg = next(d for d in docs if d['kind'] == 'ConfigMap' and d['metadata']['name'] == 'mboxgw')
                etcd = yaml.safe_load(cfg['data']['config.yaml'])['deployment']['etcd']
                self.assertEqual(etcd['user'], 'mbox-apisix')
                self.assertEqual(etcd['tls'], {'verify': True})
                self.assertTrue(all(h.startswith('https://') for h in etcd['host']))

    def test_reject_invalid_secret_and_root(self):
        sec = yaml.safe_load((ROOT / 'security/internal/security.example.yaml').read_text())
        for change in ({'user': 'root'}, {'apisix_secret': sec['root_secret']}, {'mode': 'oops'}):
            with self.assertRaises(ValueError):
                settings(dict(sec, **change))

    def test_preflight_refuses_in_place_enable_and_downgrade(self):
        for before, after in (('disabled', 'secure'), ('secure', 'disabled'), ('prepare', 'secure')):
            with self.subTest(before=before, after=after), tempfile.TemporaryDirectory() as tmp:
                sts = {'kind': 'StatefulSet', 'metadata': {'name': 'mboxgw-etcd', 'namespace': 'gw',
                       'annotations': {'gateway.mbox.local/etcd-security-mode': after}},
                       'spec': {'template': {'metadata': {'labels': {'app.kubernetes.io/name': 'mboxgw-etcd'}}}}}
                manifest = Path(tmp)/'manifest.yaml'
                manifest.write_text(yaml.safe_dump(sts))
                old = dict(sts, metadata=dict(sts['metadata'], annotations={'gateway.mbox.local/etcd-security-mode': before}))
                response = subprocess.CompletedProcess([], 0, json.dumps(old), '')
                with patch.object(sys, 'argv', ['check', 'preflight', '--manifest', str(manifest), '--context', 'isolated']), \
                     patch.object(etcd_cluster, 'run', return_value=response):
                    with self.assertRaisesRegex(RuntimeError, 'per-member migration'):
                        etcd_cluster.main()


class RealEtcdTest(unittest.TestCase):
    @unittest.skipUnless(os.environ.get('MBOX_TEST_ETCD'), 'set MBOX_TEST_ETCD to a local isolated etcd binary')
    def test_https_bootstrap_idempotence_and_permissions(self):
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
        import ipaddress
        with tempfile.TemporaryDirectory(prefix='mbox-etcd-isolated-') as directory:
            p = Path(directory)
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'mbox-test-ca')])
            now = datetime.datetime.now(datetime.timezone.utc)
            ca = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
                  .public_key(key.public_key()).serial_number(x509.random_serial_number())
                  .not_valid_before(now - datetime.timedelta(minutes=1))
                  .not_valid_after(now + datetime.timedelta(days=1))
                  .add_extension(x509.BasicConstraints(ca=True, path_length=None), True)
                  .sign(key, hashes.SHA256()))
            server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            cert = (x509.CertificateBuilder().subject_name(x509.Name([
                x509.NameAttribute(NameOID.COMMON_NAME, 'mbox-test-member')])).issuer_name(name)
                .public_key(server_key.public_key()).serial_number(x509.random_serial_number())
                .not_valid_before(now - datetime.timedelta(minutes=1)).not_valid_after(now + datetime.timedelta(days=1))
                .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), False)
                .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]), False)
                .sign(key, hashes.SHA256()))
            (p/'ca.crt').write_bytes(ca.public_bytes(serialization.Encoding.PEM))
            (p/'tls.crt').write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            (p/'tls.key').write_bytes(server_key.private_bytes(serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
            ports = []
            for _ in range(3):
                with socket.socket() as sock:
                    sock.bind(('127.0.0.1', 0))
                    ports.append(sock.getsockname()[1])
            endpoint, peer = [f'https://127.0.0.1:{port}' for port in ports[:2]]
            health = f'http://127.0.0.1:{ports[2]}'
            args = [os.environ['MBOX_TEST_ETCD'], '--name=isolated', '--data-dir='+str(p/'data'),
                '--listen-client-urls='+endpoint, '--advertise-client-urls='+endpoint,
                '--listen-peer-urls='+peer, '--initial-advertise-peer-urls='+peer,
                '--initial-cluster=isolated='+peer, '--cert-file='+str(p/'tls.crt'),
                '--key-file='+str(p/'tls.key'), '--client-cert-auth=false',
                '--peer-cert-file='+str(p/'tls.crt'), '--peer-key-file='+str(p/'tls.key'),
                '--peer-trusted-ca-file='+str(p/'ca.crt'), '--peer-client-cert-auth=true',
                '--listen-metrics-urls='+health]
            with (p/'server.log').open('w') as log:
                process = subprocess.Popen(args, stdout=log, stderr=log)
                try:
                    for _ in range(40):
                        try:
                            Client(endpoint, p/'ca.crt').call('auth/status')
                            break
                        except OSError:
                            time.sleep(0.25)
                    else:
                        self.fail('isolated etcd failed to start: '+(p/'server.log').read_text())
                    bootstrap(endpoint, p/'ca.crt', 'test-root-password', 'test-app-password')
                    bootstrap(endpoint, p/'ca.crt', 'test-root-password', 'test-app-password')
                    with self.assertRaises(AuthError):
                        bootstrap(endpoint, p/'ca.crt', 'wrong-root-password', 'test-app-password')
                    with self.assertRaises(AuthError):
                        bootstrap(endpoint, p/'ca.crt', 'test-root-password', 'wrong-password')
                    app = Client(endpoint, p/'ca.crt')
                    app.login('mbox-apisix', 'test-app-password')
                    app.call('kv/put', {'key': b64('/apisix/routes/test'), 'value': b64('isolated')})
                    self.assertEqual(app.call('kv/range', {'key': b64('/apisix/routes/test')})['count'], '1')
                    for outside in ('/apisix-other', '/other'):
                        with self.assertRaises(AuthError):
                            app.call('kv/put', {'key': b64(outside), 'value': b64('denied')})
                    # Separate health endpoint must work with authentication enabled on both versions.
                    ctl = str(Path(os.environ['MBOX_TEST_ETCD']).with_name('etcdctl.exe' if os.name == 'nt' else 'etcdctl'))
                    import urllib.request
                    for path in ('/health', '/health?serializable=true'):
                        with urllib.request.urlopen(health+path, timeout=3) as response:
                            self.assertEqual(response.status, 200)
                    revision = app.call('kv/range', {'key': b64('/apisix/routes/test')})['header']['revision']
                    watch = subprocess.Popen([ctl, '--endpoints='+endpoint, '--cacert='+str(p/'ca.crt'),
                        'watch', '/apisix/', '--prefix', '--rev='+revision],
                        env=dict(os.environ, ETCDCTL_USER='mbox-apisix', ETCDCTL_PASSWORD='test-app-password'),
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    try:
                        watch.communicate(timeout=2)
                    except subprocess.TimeoutExpired:
                        watch.terminate()
                    output, _ = watch.communicate(timeout=5)
                    self.assertIn(b'isolated', output)
                finally:
                    process.terminate()
                    process.wait(timeout=15)
            self.check_member_migration(p)

    def check_member_migration(self, p):
        """Three real members: HTTP -> prepared trust -> per-member HTTPS, data retained."""
        import json
        import ssl
        import urllib.request
        ports = []
        while len(ports) < 6:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
                port = sock.getsockname()[1]
                if port not in ports:
                    ports.append(port)
        client_urls = [f'http://127.0.0.1:{port}' for port in ports[:3]]
        peer_urls = [f'http://127.0.0.1:{port}' for port in ports[3:]]
        initial = ','.join(f'm{i}={url}' for i, url in enumerate(peer_urls))
        tls = ['--cert-file='+str(p/'tls.crt'), '--key-file='+str(p/'tls.key'),
               '--client-cert-auth=false', '--peer-cert-file='+str(p/'tls.crt'),
               '--peer-key-file='+str(p/'tls.key'), '--peer-trusted-ca-file='+str(p/'ca.crt'),
               '--peer-client-cert-auth=true']
        processes = [None]*3
        logs = [(p/f'm{i}.log').open('w') for i in range(3)]
        context = ssl.create_default_context(cafile=str(p/'ca.crt'))

        def call(i, path, body=None):
            req = urllib.request.Request(client_urls[i]+'/v3/'+path,
                json.dumps(body or {}).encode(), {'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, context=context, timeout=3) as response:
                return json.load(response)

        def start(i, prepared):
            if processes[i]:
                processes[i].terminate()
                processes[i].wait(timeout=10)
            command = [os.environ['MBOX_TEST_ETCD'], f'--name=m{i}', '--data-dir='+str(p/f'm{i}'),
                '--listen-client-urls='+client_urls[i], '--advertise-client-urls='+client_urls[i],
                '--listen-peer-urls='+peer_urls[i], '--initial-advertise-peer-urls='+peer_urls[i],
                '--initial-cluster='+(initial.replace('http:', 'https:') if client_urls[i].startswith('https:') else initial)]
            processes[i] = subprocess.Popen(command+(tls if prepared else []), stdout=logs[i], stderr=logs[i])

        def ready():
            for _ in range(60):
                try:
                    for i in range(3):
                        self.assertTrue(int(call(i, 'maintenance/status').get('leader', 0)))
                        call(i, 'kv/range', {'key': b64('/apisix/migration')})
                    return
                except (OSError, AssertionError):
                    time.sleep(0.2)
            self.fail('three-member migration lost quorum/read availability')

        try:
            for i in range(3):
                start(i, False)
            ready()
            call(0, 'kv/put', {'key': b64('/apisix/migration'), 'value': b64('retained')})
            for i in range(3):
                start(i, True)
                ready()
            members = {m['name']: m['ID'] for m in call(0, 'cluster/member/list')['members']}
            for i in range(3):
                peer_urls[i] = peer_urls[i].replace('http:', 'https:')
                call((i+1)%3, 'cluster/member/update', {'ID': members[f'm{i}'], 'peerURLs': [peer_urls[i]]})
                client_urls[i] = client_urls[i].replace('http:', 'https:')
                start(i, True)
                ready()
            bootstrap(client_urls[0], p/'ca.crt', 'migration-root-password', 'migration-app-password')
            for endpoint in client_urls:
                app = Client(endpoint, p/'ca.crt')
                app.login('mbox-apisix', 'migration-app-password')
                self.assertEqual(app.call('kv/range', {'key': b64('/apisix/migration')})['kvs'][0]['value'], b64('retained'))
        finally:
            for process in processes:
                if process:
                    process.terminate()
                    process.wait(timeout=10)
            for log in logs:
                log.close()


if __name__ == '__main__':
    unittest.main()
