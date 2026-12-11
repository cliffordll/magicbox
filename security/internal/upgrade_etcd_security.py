"""Journaled HTTP -> TLS -> RBAC migration of an existing managed etcd cluster."""
import contextlib
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlsplit
import uuid

import yaml

from etcd_auth import Client, bootstrap
from etcd_security import apply
from prepare_etcd_security import kubectl, private_path, save, validate
from renew_etcd_security import ready, verify_member
from reset_etcd_ca import wait_for
from trust_store import targets
from kube_spec import same_spec


def digest(path):
    result = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(chunk)
    return result.hexdigest()


@contextlib.contextmanager
def endpoint(material, pod, tls=False):
    ident = material['identity']
    with tempfile.TemporaryDirectory(prefix='mbox-upgrade-ca-') as tmp:
        ca = Path(tmp)/'ca.crt'
        ca.write_text(material['ca.crt'], encoding='utf-8')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        process = subprocess.Popen(['kubectl', '--context', ident['context'], '-n', ident['namespace'],
            'port-forward', '--address=127.0.0.1', 'pod/'+pod, f'{port}:2379'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            address = f"{'https' if tls else 'http'}://127.0.0.1:{port}"
            if tls:
                client = Client(address, ca)
            else:
                # Plain HTTP is permitted ONLY through this loopback port-forward during migration.
                client = Client.__new__(Client)
                client.endpoint, client.context, client.token = address, None, ''
            for _ in range(30):
                if process.poll() is not None:
                    raise RuntimeError('migration port-forward exited')
                try:
                    with socket.create_connection(('127.0.0.1', port), timeout=1):
                        break
                except OSError:
                    time.sleep(1)
            else:
                raise RuntimeError('migration port-forward timed out')
            yield client, ca
        finally:
            process.terminate()
            process.wait(timeout=10)


def snapshot(material, pod, path):
    """Verified binary snapshot, stored with the same protection as private credentials."""
    ident = material['identity']
    base = ['kubectl', '--context', ident['context'], '-n', ident['namespace'], 'exec', pod, '-c', 'etcd', '--']
    remote = '/tmp/mbox-security-' + uuid.uuid4().hex + '.db'
    def run(args):
        result = subprocess.run(base + args, capture_output=True)
        if result.returncode:
            raise RuntimeError('etcd snapshot command failed; require etcdctl/etcdutl before migration')
        return result.stdout
    temporary = None
    try:
        run(['etcdctl', '--endpoints=http://127.0.0.1:2379', 'snapshot', 'save', remote])
        report = json.loads(run(['etcdutl', 'snapshot', 'status', remote, '-w', 'json']))
        if not report.get('revision') or not report.get('totalSize'):
            raise RuntimeError('snapshot status is invalid')
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            private_path(temporary)
            result = subprocess.run(base + ['cat', remote], stdout=stream, stderr=subprocess.PIPE)
            stream.flush()
            os.fsync(stream.fileno())
        if result.returncode or temporary.stat().st_size < int(report['totalSize']):
            raise RuntimeError('snapshot download is incomplete')
        os.replace(temporary, path)
        return {'sha256': digest(path), 'status': report}
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)
        subprocess.run(base + ['rm', '-f', remote], capture_output=True)


def upgrade(material, ident, trust, path, manifest, call=kubectl, connect=endpoint,
            backup=snapshot, authenticate=bootstrap, verify=verify_member):
    validate(material, ident, trust)
    expected_sts, expected_gw, sec = targets(manifest)
    if sec['mode'] != 'secure':
        raise ValueError('upgrade target must be secure')
    ctx, ns, name = ident['context'], ident['namespace'], ident['statefulset']
    gw_name = expected_gw['metadata']['name']
    def get(kind, name, missing=False):
        return call(ctx, ['-n', ns, 'get', kind, name] + (['--ignore-not-found'] if missing else []) + ['-o', 'json'])
    uid = call(ctx, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    if not uid or material.get('cluster_uid') != uid:
        raise ValueError('upgrade credentials belong to another cluster')
    journal_path = path.parent/'upgrade.json'
    sts, gateway = get('statefulset', name), get('deployment', gw_name)
    pods = [f'{name}-{i}' for i in range(ident['replicas'])]
    def verify_gateway_configuration():
        live = get('deployment', gw_name)
        containers = live['spec']['template']['spec']['containers']
        apisix = next(c for c in containers if c['name'] == 'apisix')
        if not any(e.get('name') == 'MBOX_ETCD_PASSWORD' and
                   e.get('valueFrom', {}).get('secretKeyRef', {}).get('name') == sec['apisix_secret']
                   for e in apisix.get('env', [])):
            raise ValueError('etcd is secure but gateway credentials have not been migrated')
        configs = []
        for volume in live['spec']['template']['spec'].get('volumes', []):
            if 'configMap' in volume:
                cm = get('configmap', volume['configMap']['name'])
                if 'config.yaml' in cm.get('data', {}):
                    configs.append(yaml.safe_load(cm['data']['config.yaml']))
        if len(configs) != 1:
            raise ValueError('gateway configuration is ambiguous')
        etcd = configs[0].get('deployment', {}).get('etcd', {})
        if (etcd.get('user') != sec['user'] or not etcd.get('host') or
                any(not url.startswith('https://') for url in etcd['host']) or
                etcd.get('tls', {}).get('verify') is not True):
            raise ValueError('gateway has not completed verified HTTPS/credential migration')
    if journal_path.exists():
        private_path(journal_path)
        journal = json.loads(journal_path.read_text(encoding='utf-8'))
        if journal['cluster_uid'] != uid or journal['material'] != material:
            raise ValueError('migration journal/credentials mismatch')
    else:
        mode = sts['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode', 'disabled')
        if mode == 'secure':
            for pod in pods:
                verify(material, pod, True)
            verify_gateway_configuration()
            print('etcd 已启用 HTTPS 和认证，无需再次迁移。', flush=True)
            return
        if mode != 'disabled':
            raise ValueError('partially migrated environment has no journal; do not infer its migration state')
        if sts['spec'].get('replicas', 1) != ident['replicas']:
            raise ValueError('configured etcd replica count differs from live cluster')
        if gateway['spec'].get('replicas', 1) < 1:
            raise ValueError('gateway desired replica count must be positive')
        configs = []
        for v in gateway['spec']['template']['spec'].get('volumes', []):
            if 'configMap' in v:
                cm = get('configmap', v['configMap']['name'])
                if 'config.yaml' in cm.get('data', {}):
                    configs.append(cm)
        if len(configs) != 1:
            raise ValueError('cannot identify the mounted APISIX configuration')
        config = yaml.safe_load(configs[0]['data']['config.yaml'])
        hosts = config.get('deployment', {}).get('etcd', {}).get('host', [])
        if not hosts or any(not h.startswith('http://') for h in hosts):
            raise ValueError('only existing anonymous HTTP etcd is eligible for initial upgrade')
        journal = {'cluster_uid': uid, 'material': material, 'original': [sts, gateway, configs[0]],
                   'phase': 0, 'members': {}, 'restarts': {}}
    original_sts, original_gw, original_cm = journal['original']
    for live, original in ((sts, original_sts), (gateway, original_gw)):
        if live['metadata']['uid'] != original['metadata']['uid']:
            raise ValueError('workload was recreated during migration')
    if get('configmap', original_cm['metadata']['name'])['metadata']['uid'] != original_cm['metadata']['uid']:
        raise ValueError('APISIX configuration was recreated during migration')
    for hpa in call(ctx, ['-n', ns, 'get', 'hpa', '-o', 'json']).get('items', []):
        ref = hpa['spec']['scaleTargetRef']
        if (ref['kind'], ref['name']) in (('StatefulSet', name), ('Deployment', gw_name)):
            raise ValueError('disable target workload autoscaling during migration')
    # Always render from the saved LIVE resources, preserving images/storage and business configuration.
    stages = {}
    for mode in ('prepare', 'tls', 'secure'):
        docs = list(yaml.safe_load_all(apply(yaml.safe_dump_all(journal['original']), dict(sec, mode=mode))))
        stage_sts, stage_gw, _ = targets(yaml.safe_dump_all(docs))
        stage_sts['spec']['template']['metadata'].setdefault('annotations', {})['gateway.mbox.local/security-upgrade-stage'] = mode
        stages[mode] = (stage_sts, stage_gw, docs)
    if not any(same_spec(sts, candidate) for candidate in [original_sts] + [v[0] for v in stages.values()]):
        raise ValueError('etcd specification changed outside migration')
    allowed = {0: ('disabled',), 1: ('disabled', 'prepare'), 2: ('prepare', 'tls'),
               3: ('tls', 'secure'), 4: ('secure',), 5: ('secure',)}
    if sts['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode', 'disabled') not in allowed[journal['phase']]:
        raise ValueError('live security stage conflicts with recovery journal; refusing downgrade')
    if not any(same_spec(gateway, candidate, True) for candidate in (original_gw, stages['secure'][1])):
        raise ValueError('gateway specification changed outside migration')
    if gateway['spec'].get('replicas', 1) not in (0, original_gw['spec'].get('replicas', 1)):
        raise ValueError('gateway replica count changed outside migration')
    def persist():
        save(journal_path, journal)
    def health(pod, tls=False, auth=False):
        with connect(material, pod, tls) as (client, _):
            if auth:
                client.login('root', material['root-password'])
            status = client.call('maintenance/status')
            if not status.get('leader') or status.get('errors'):
                raise RuntimeError('etcd reports unhealthy membership')
            client.call('kv/range', {'key': 'L2FwaXNpeA==', 'count_only': True})
            return status
    if not journal_path.exists():
        # Readiness and identity checks happen before gateway interruption or workload changes.
        for pod in pods:
            if not ready(get('pod', pod)):
                raise ValueError('all etcd members must be healthy before migration')
            with connect(material, pod, False) as (client, _):
                if client.call('auth/status').get('enabled') or client.call('auth/user/list').get('users'):
                    raise ValueError('existing auth/users need a reviewed migration; passwords will not be reset')
                status = health(pod)
                member_id = str(status['header']['member_id'])
                members = client.call('cluster/member/list')['members']
                if len(members) != len(pods) or any(m.get('isLearner') for m in members):
                    raise ValueError('expected a stable cluster with no learners')
                member = next(m for m in members if str(m['ID']) == member_id)
                if len(member.get('peerURLs', [])) != 1 or not member.get('clientURLs'):
                    raise ValueError('unsupported member address layout')
                for url in member['peerURLs'] + member['clientURLs']:
                    parsed = urlsplit(url)
                    if parsed.scheme != 'http' or parsed.hostname not in ident['dns'] + ident['ips']:
                        raise ValueError('live member URLs are not covered by the generated certificate SANs')
                journal['members'][pod] = member
        if len({str(m['ID']) for m in journal['members'].values()}) != len(pods):
            raise ValueError('duplicate member identities')
        save(path.parent/'upgrade-backup.json', journal)
        persist()
    def replace(obj):
        obj = copy.deepcopy(obj); obj.pop('status', None)
        return call(ctx, ['replace', '-f', '-', '-o', 'json'], obj)
    def gateway_replicas(count, secure=False):
        current = get('deployment', gw_name)
        target = stages['secure'][1] if secure else original_gw
        if not any(same_spec(current, c, True) for c in (original_gw, stages['secure'][1])):
            raise ValueError('concurrent gateway change')
        desired = copy.deepcopy(target['spec']); desired['replicas'] = count
        if not same_spec(current, {'spec': desired}):
            current['spec'] = desired
            replace(current)
    def gateway_pods():
        selector = ','.join(k+'='+v for k,v in original_gw['spec']['selector']['matchLabels'].items())
        return call(ctx, ['-n', ns, 'get', 'pods', '-l', selector, '-o', 'json'])['items']
    if journal['phase'] < 1:
        print('升级 1/5：暂停网关，保存并校验 etcd 快照。', flush=True)
        gateway_replicas(0)
        wait_for(lambda: not gateway_pods(), 'gateway did not stop')
        journal['snapshot'] = backup(material, pods[0], path.parent/'etcd-before-upgrade.db')
        journal['phase'] = 1; persist()
    saved_snapshot = path.parent/'etcd-before-upgrade.db'
    if not saved_snapshot.exists() or digest(saved_snapshot) != journal['snapshot']['sha256']:
        raise ValueError('migration snapshot is missing or changed')
    def stage(mode, auth=False):
        current = get('statefulset', name)
        target = stages[mode][0]
        if not same_spec(current, target) or current['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode') != mode:
            current['spec'] = copy.deepcopy(target['spec'])
            current['metadata'].setdefault('annotations', {})['gateway.mbox.local/etcd-security-mode'] = mode
            replace(current)
        for pod in pods:
            key = mode + '/' + pod
            current_pod = get('pod', pod)
            if key not in journal['restarts']:
                journal['restarts'][key] = current_pod['metadata']['uid']; persist()
            before = journal['restarts'][key]
            if current_pod['metadata']['uid'] == before:
                if mode == 'tls':
                    with connect(material, pod, False) as (client, _):
                        original = journal['members'][pod]
                        members = client.call('cluster/member/list')['members']
                        actual = next(m for m in members if str(m['ID']) == str(original['ID']))
                        desired = [u.replace('http://','https://',1) for u in original['peerURLs']]
                        if actual['peerURLs'] not in (original['peerURLs'], desired):
                            raise ValueError('member peer URLs changed outside migration')
                        if actual['peerURLs'] != desired:
                            client.call('cluster/member/update', {'ID': str(original['ID']), 'peerURLs': desired})
                call(ctx, ['-n', ns, 'delete', 'pod', pod, '--wait=true', '--timeout=5m', '-o', 'json'])
            def restarted():
                obj = get('pod', pod, True)
                return obj and obj['metadata']['uid'] != before and ready(obj) and obj['metadata'].get(
                    'annotations', {}).get('gateway.mbox.local/security-upgrade-stage') == mode
            wait_for(restarted, 'member did not restart into '+mode)
            health(pod, mode != 'prepare', auth)
    if journal['phase'] < 2:
        print('升级 2/5：逐成员加载证书，保持现有连接。', flush=True)
        stage('prepare')
        journal['phase'] = 2; persist()
    if journal['phase'] < 3:
        print('升级 3/5：逐成员切换 HTTPS。', flush=True)
        stage('tls')
        journal['phase'] = 3; persist()
    if journal['phase'] < 4:
        print('升级 4/5：启用账号认证，验证访问权限。', flush=True)
        with connect(material, pods[0], True) as (client, ca):
            authenticate(client.endpoint, ca, material['root-password'], material['apisix-password'], sec['user'])
        stage('secure', True)
        for pod in pods:
            verify(material, pod, True)
        journal['phase'] = 4; persist()
    if journal['phase'] < 5:
        print('升级 5/5：切换网关配置并恢复服务。', flush=True)
        # Delete exact obsolete route keys while the gateway is stopped. No range deletion.
        with connect(material, pods[0], True) as (client, _):
            client.login('root', material['root-password'])
            for route in ('mbox-agent-lifecycle', 'mbox-agent-stream'):
                key = base64.b64encode(('/apisix/routes/' + route).encode()).decode()
                client.call('kv/deleterange', {'key': key})
                if client.call('kv/range', {'key': key}).get('kvs'):
                    raise RuntimeError('legacy management route cleanup failed')
        desired_cm = next(d for d in stages['secure'][2] if d['kind']=='ConfigMap' and 'config.yaml' in d.get('data',{}))
        live_cm = get('configmap', original_cm['metadata']['name'])
        if live_cm['data'] not in (original_cm['data'], desired_cm['data']):
            raise ValueError('APISIX configuration changed outside migration')
        if live_cm['data'] != desired_cm['data']:
            live_cm['data'] = desired_cm['data']; replace(live_cm)
        security_cm = next(d for d in stages['secure'][2] if d['kind']=='ConfigMap' and 'security.yaml' in d.get('data',{}))
        existing = get('configmap', security_cm['metadata']['name'], True)
        if existing and existing.get('data') != security_cm['data']:
            raise ValueError('security configuration conflicts with migration')
        if not existing:
            call(ctx, ['create','-f','-','-o','json'], security_cm)
        gateway_replicas(original_gw['spec'].get('replicas',1), secure=True)
        wait_for(lambda: len(gateway_pods()) == original_gw['spec'].get('replicas',1) and
                 all(ready(p) for p in gateway_pods()), 'gateway did not recover')
        verify_gateway_configuration()
        journal['phase'] = 5; persist()
    save(path.parent/'upgrade-backup.json', journal)
    journal_path.unlink()
    print('HTTPS 和认证升级完成；环境配置保持 secure。请验证真实业务。', flush=True)
