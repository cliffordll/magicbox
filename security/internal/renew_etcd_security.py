"""Same-CA leaf renewal with persistent recovery state; never rotate passwords."""
import copy
import datetime as dt
import json
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from etcd_auth import Client
from prepare_etcd_security import PEM, kubectl, private_path, save, secret_objects, validate


def issue(old, ident, trust, days):
    validate(old, ident, trust, allow_expired_leaves=True)
    now = dt.datetime.now(dt.timezone.utc)
    ca = x509.load_pem_x509_certificate(old['ca.crt'].encode())
    if ca.not_valid_after_utc <= now + dt.timedelta(days=days):
        raise ValueError('CA validity does not cover renewal; a separate CA migration is required')
    ca_key = serialization.load_pem_private_key(old['ca.key'].encode(), password=None)
    new = copy.deepcopy(old)
    for role in ('server', 'peer'):
        previous = x509.load_pem_x509_certificate(old[role + '.crt'].encode())
        key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
        builder = (x509.CertificateBuilder().subject_name(previous.subject).issuer_name(ca.subject)
                   .public_key(key.public_key()).serial_number(x509.random_serial_number())
                   .not_valid_before(now - dt.timedelta(minutes=5))
                   .not_valid_after(now + dt.timedelta(days=days)))
        for ext in previous.extensions:
            builder = builder.add_extension(ext.value, ext.critical)
        new[role + '.crt'] = builder.sign(ca_key, hashes.SHA256()).public_bytes(PEM).decode()
        new[role + '.key'] = key.private_bytes(PEM, serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption()).decode()
    validate(new, ident, trust)
    return new


def ready(pod):
    return not pod['metadata'].get('deletionTimestamp') and any(
        c.get('type') == 'Ready' and c.get('status') == 'True'
        for c in pod.get('status', {}).get('conditions', []))


def verify_member(material, pod, require_renewed=False):
    """Verify TLS, root/APISIX login and a quorum-backed read, without modifying RBAC."""
    ident = material['identity']
    with tempfile.TemporaryDirectory(prefix='mbox-renew-ca-') as tmp:
        ca = Path(tmp) / 'ca.crt'
        ca.write_text(material['ca.crt'], encoding='utf-8')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        process = subprocess.Popen(['kubectl', '--context', ident['context'], '-n', ident['namespace'],
            'port-forward', '--address=127.0.0.1', 'pod/' + pod, f'{port}:2379'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(30):
                if process.poll() is not None:
                    break
                try:
                    root = Client(f'https://127.0.0.1:{port}', ca)
                    if require_renewed:
                        with socket.create_connection(('127.0.0.1', port), timeout=15) as raw:
                            with root.context.wrap_socket(raw, server_hostname='127.0.0.1') as tls:
                                served = x509.load_der_x509_certificate(tls.getpeercert(binary_form=True))
                        expected = x509.load_pem_x509_certificate(material['server.crt'].encode())
                        if served.fingerprint(hashes.SHA256()) != expected.fingerprint(hashes.SHA256()):
                            raise RuntimeError('etcd has not loaded the renewed server certificate')
                    root.login('root', material['root-password'])
                    if not root.call('auth/status').get('enabled'):
                        raise RuntimeError('etcd authentication is disabled')
                    status = root.call('maintenance/status')
                    if not status.get('leader') or status.get('errors'):
                        raise RuntimeError('etcd has no leader or reports errors')
                    app = Client(f'https://127.0.0.1:{port}', ca)
                    app.login(ident['security']['user'], material['apisix-password'])
                    app.call('kv/range', {'key': 'L2FwaXNpeA==', 'count_only': True})
                    return
                except (OSError, RuntimeError):
                    time.sleep(1)
            raise RuntimeError('renewal health/authentication check failed; stop and rerun after recovery')
        finally:
            process.terminate()
            process.wait(timeout=10)


def renew(material, ident, trust, path, days=365, call=kubectl, verify=verify_member):
    print('检查续期材料和目标集群……', flush=True)
    journal_path = path.parent / 'renewal.json'
    backup_path = path.parent / 'renewal-backup.json'
    if journal_path.exists():
        private_path(journal_path)
        journal = json.loads(journal_path.read_text(encoding='utf-8'))
        old, new = journal['old'], journal['new']
        if material not in (old, new):
            raise ValueError('local state differs from pending renewal; manual recovery required')
        validate(old, ident, trust, allow_expired_leaves=True)
        validate(new, ident, trust)
        unchanged = set(old) - {'server.crt', 'server.key', 'peer.crt', 'peer.key'}
        if set(new) != set(old) or any(old[k] != new[k] for k in unchanged):
            raise ValueError('pending renewal changed CA, credentials or environment')
    else:
        old = material
        new = issue(old, ident, trust, days)
        journal = {'old': old, 'new': new}
    ctx, ns, name = ident['context'], ident['namespace'], ident['statefulset']
    uid = call(ctx, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    if not uid or old.get('cluster_uid') != uid:
        raise ValueError('renewal requires the original bound cluster')
    sts = call(ctx, ['-n', ns, 'get', 'statefulset', name, '-o', 'json'])
    if (sts['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode') != 'secure'
            or sts['spec'].get('replicas', 1) != ident['replicas']
            or sts['spec'].get('updateStrategy', {}).get('type') != 'OnDelete'):
        raise ValueError('renewal requires the existing secure OnDelete StatefulSet with unchanged replicas')
    mounted = {v.get('secret', {}).get('secretName') for v in sts['spec']['template']['spec'].get('volumes', [])}
    if not {ident['security'][k] for k in ('server_tls_secret', 'peer_tls_secret')} <= mounted:
        raise ValueError('StatefulSet does not mount the expected TLS Secrets')
    pods = [f'{name}-{i}' for i in range(ident['replicas'])]
    def get_pod(pod):
        obj = call(ctx, ['-n', ns, 'get', 'pod', pod, '--ignore-not-found', '-o', 'json'])
        if obj and not any(o.get('uid') == sts['metadata']['uid'] and o.get('controller')
                           for o in obj['metadata'].get('ownerReferences', [])):
            raise ValueError('etcd Pod owner changed; refusing restart')
        return obj
    from etcd_workload import check_members
    check_members(sts, [get_pod(p) for p in pods])
    # Validate all five Secrets before any mutation; only the two TLS Secrets may change.
    changes = []
    for previous, target in zip(secret_objects(old), secret_objects(new)):
        obj = call(ctx, ['-n', ns, 'get', 'secret', target['metadata']['name'], '-o', 'json'])
        if obj.get('type') != target['type'] or obj.get('data') not in (previous['data'], target['data']):
            raise ValueError('cluster Secret differs from renewal state; refusing overwrite')
        if obj.get('data') != target['data']:
            if obj.get('immutable'):
                raise ValueError('TLS Secret is immutable; a reviewed migration is required')
            changes.append((obj, target))
    if not journal_path.exists():
        # Unhealthy/expired clusters require recovery, not blind rolling deletion.
        existing = [get_pod(p) for p in pods]
        if not all(p and ready(p) for p in existing):
            raise ValueError('etcd is not Ready; recover cluster health before rolling renewal')
        save(backup_path, old)
        save(journal_path, journal)  # persist recovery material BEFORE first Secret mutation
    for obj, target in changes:
        obj['data'] = target['data']
        updated = call(ctx, ['replace', '-f', '-', '-o', 'json'], obj)  # resourceVersion CAS
        if updated.get('data') != target['data']:
            raise RuntimeError('Secret changed by admission; stop and inspect before retry')
    print('证书 Secret 已核对或更新；开始逐成员检查和重启。', flush=True)
    # Newly-created pods mount the renewed Secrets. OnDelete avoids concurrent automatic rolls.
    for pod in pods:
        deadline = time.monotonic() + 300
        while True:
            current = [get_pod(p) for p in pods]
            if all(p and ready(p) for p in current):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError('etcd not Ready; renewal saved, rerun after cluster recovery')
            time.sleep(2)
        # Check a quorum-backed read before taking another member down.
        verify(new, pod)
        print('重启 etcd 成员：' + pod, flush=True)
        before = get_pod(pod)['metadata']['uid']
        call(ctx, ['-n', ns, 'delete', 'pod', pod, '--wait=true', '--timeout=5m', '-o', 'json'])
        deadline = time.monotonic() + 300
        while True:
            replacement = get_pod(pod)
            if replacement and replacement['metadata']['uid'] != before and ready(replacement):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError('member restart timed out; renewal saved, rerun after recovery')
            time.sleep(2)
        verify(new, pod, True)
        print('新证书及认证检查通过：' + pod, flush=True)
    save(path, new)
    journal_path.unlink()
