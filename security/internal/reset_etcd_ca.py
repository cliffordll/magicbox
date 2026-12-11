"""Coordinated CA replacement for managed persistent etcd; never mutate its database."""
import base64
import copy
import json
import time

from prepare_etcd_security import generate, validate, save, private_path, kubectl, secret_objects
from renew_etcd_security import ready, verify_member
from trust_store import targets, original_bundle


def wait_for(predicate, description, timeout=300):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise RuntimeError(description + '; reset journal retained, rerun reset-ca.sh after resolving the issue')
        time.sleep(2)


def reset_ca(ident, trust, path, manifest, days=365, call=kubectl, verify=verify_member):
    if (path.parent / 'renewal.json').exists():
        raise ValueError('certificate renewal is pending; resolve that operation before resetting CA')
    rendered_sts, rendered_gw, sec = targets(manifest)
    if sec['mode'] != 'secure':
        raise ValueError('reset requires a previously secured deployment; use migration for anonymous etcd')
    ctx, ns = ident['context'], ident['namespace']
    sts_name, gw_name = ident['statefulset'], rendered_gw['metadata']['name']
    if rendered_gw['metadata']['namespace'] != ns:
        raise ValueError('gateway and etcd must share a namespace')
    def get(kind, name):
        return call(ctx, ['-n', ns, 'get', kind, name, '-o', 'json'])
    uid = call(ctx, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    sts, gw = get('statefulset', sts_name), get('deployment', gw_name)
    journal_path = path.parent / 'reset.json'
    old_secrets = [get('secret', sec[k]) for k in
                   ('ca_secret', 'server_tls_secret', 'peer_tls_secret', 'root_secret', 'apisix_secret')]
    if journal_path.exists():
        private_path(journal_path)
        journal = json.loads(journal_path.read_text(encoding='utf-8'))
        new = journal['new']
        if journal['cluster_uid'] != uid or new['identity'] != ident:
            raise ValueError('CA reset journal belongs to another cluster/environment')
        validate(new, ident, trust)
    else:
        if not uid:
            raise ValueError('missing cluster UID')
        if path.exists():
            private_path(path)
            local = json.loads(path.read_text(encoding='utf-8'))
            if local['identity'] != ident or local.get('cluster_uid') != uid:
                raise ValueError('local materials belong to another cluster/environment')
        if original_bundle(old_secrets[0]['data']) != trust:
            raise ValueError('local original trust differs from cluster; refusing to discard upstream CA trust')
        if (sts['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode') != 'secure'
                or sts['spec'].get('replicas', 1) != ident['replicas']
                or sts['spec'].get('updateStrategy', {}).get('type') != 'OnDelete'):
            raise ValueError('expected the secure OnDelete StatefulSet with unchanged replica count')
        if ident['replicas'] > 1 and sts['spec'].get('podManagementPolicy', 'OrderedReady') != 'Parallel':
            raise ValueError('multi-member CA recovery requires Parallel pod management; no automatic StatefulSet recreation')
        retention = sts['spec'].get('persistentVolumeClaimRetentionPolicy', {})
        if retention.get('whenScaled', 'Retain') != 'Retain':
            raise ValueError('PVC retention must be Retain when scaling; refusing data-loss risk')
        # Managed layouts persist etcd in StatefulSet volume claim templates.
        claims = sts['spec'].get('volumeClaimTemplates', [])
        if not claims:
            raise ValueError('CA reset requires managed persistent volume claims')
        for claim in claims:
            for i in range(ident['replicas']):
                pvc = get('pvc', f"{claim['metadata']['name']}-{sts_name}-{i}")
                if pvc.get('status', {}).get('phase') != 'Bound':
                    raise ValueError('all existing etcd PVCs must remain Bound')
                if any(ref.get('kind') == 'Pod' for ref in pvc.get('metadata', {}).get('ownerReferences', [])):
                    raise ValueError('PVC still has a Pod deletion owner; wait for Retain policy reconciliation')
        for obj, names in ((sts, {sec[k] for k in ('ca_secret', 'server_tls_secret', 'peer_tls_secret')}),
                           (gw, {sec['ca_secret']})):
            mounted = {v.get('secret', {}).get('secretName') for v in obj['spec']['template']['spec'].get('volumes', [])}
            if not names <= mounted:
                raise ValueError('workloads do not mount the expected security Secrets')
        from etcd_workload import check_members
        selector = ','.join(k+'='+v for k, v in sts['spec']['selector']['matchLabels'].items())
        members = call(ctx, ['-n', ns, 'get', 'pods', '-l', selector, '-o', 'json'])['items']
        # Expired certificates may make members unready: CA recovery must remain possible.
        check_members(sts, members, require_ready=False)
        if gw['spec'].get('replicas', 1) < 1:
            raise ValueError('gateway desired replicas must be positive before beginning CA reset')
        new = generate(ident, trust, days)
        new['cluster_uid'] = uid
        # Recover credentials from Kubernetes, even when the local CA key is gone.
        new['root-password'] = base64.b64decode(old_secrets[3]['data']['password']).decode()
        new['apisix-password'] = base64.b64decode(old_secrets[4]['data']['password']).decode()
        validate(new, ident, trust)
        journal = {'cluster_uid': uid, 'new': new, 'secrets': old_secrets,
                   'sts': sts, 'gateway': gw, 'phase': 0}
    # Do all compatibility checks before stopping anything; repeat on resume.
    for live, original in ((sts, journal['sts']), (gw, journal['gateway'])):
        if live['metadata']['uid'] != original['metadata']['uid']:
            raise ValueError('workload was recreated during CA recovery')
        before, after = copy.deepcopy(original['spec']), copy.deepcopy(live['spec'])
        before.pop('replicas', None)
        after.pop('replicas', None)
        if before != after or live['spec'].get('replicas', 1) not in (0, original['spec'].get('replicas', 1)):
            raise ValueError('workload specification changed during CA recovery')
    for hpa in call(ctx, ['-n', ns, 'get', 'hpa', '-o', 'json']).get('items', []):
        target = hpa['spec']['scaleTargetRef']
        if (target.get('kind'), target.get('name')) in (('StatefulSet', sts_name), ('Deployment', gw_name)):
            raise ValueError('disable autoscaling for the managed workloads before CA reset')
    desired = secret_objects(new)
    if any(old['data'] != target['data'] for old, target in zip(journal['secrets'][3:], desired[3:])):
        raise ValueError('reset must preserve password Secrets exactly')
    for live, old, target in zip(old_secrets, journal['secrets'], desired):
        if (live['metadata']['uid'] != old['metadata']['uid'] or live.get('type') != target['type']
                or live.get('data') not in (old['data'], target['data'])):
            raise ValueError('Secret changed outside the CA reset; refusing overwrite')
        if live.get('immutable') and live['data'] != target['data']:
            raise ValueError('immutable certificate Secret cannot be reset in place')
        if journal['phase'] >= 2 and live['data'] != target['data']:
            raise ValueError('CA reset Secret reverted unexpectedly')
    if not journal_path.exists():
        save(path.parent / 'reset-backup.json', journal)
        save(journal_path, journal)  # durable new CA before ANY workload/Secret mutation
    def phase(number):
        journal['phase'] = number
        save(journal_path, journal)
    def replicas(kind, name, desired_count):
        obj = get(kind, name)
        expected = journal['sts'] if kind == 'statefulset' else journal['gateway']
        if obj['metadata']['uid'] != expected['metadata']['uid']:
            raise ValueError('workload identity changed')
        if obj['spec'].get('replicas', 1) != desired_count:
            obj['spec']['replicas'] = desired_count
            obj.pop('status', None)
            call(ctx, ['replace', '-f', '-', '-o', 'json'], obj)
    def pods_for(obj):
        selector = ','.join(k + '=' + v for k, v in obj['spec']['selector']['matchLabels'].items())
        return call(ctx, ['-n', ns, 'get', 'pods', '-l', selector, '-o', 'json'])['items']
    if journal['phase'] < 1:
        print('CA 重置：暂停网关并协调停止 etcd Pod，保留全部 PVC。', flush=True)
        replicas('deployment', gw_name, 0)
        wait_for(lambda: not pods_for(journal['gateway']), 'gateway did not stop')
        replicas('statefulset', sts_name, 0)
        wait_for(lambda: not pods_for(journal['sts']), 'etcd members did not stop')
        phase(1)
    if journal['phase'] < 2:
        print('CA 重置：更新 CA 和证书；不修改账号密码。', flush=True)
        for old, target in zip(journal['secrets'], desired):
            live = get('secret', target['metadata']['name'])
            if live['data'] not in (old['data'], target['data']):
                raise ValueError('concurrent Secret update detected')
            if live['data'] != target['data']:
                live['data'] = target['data']
                result = call(ctx, ['replace', '-f', '-', '-o', 'json'], live)
                if result.get('data') != target['data']:
                    raise RuntimeError('Secret changed by admission; recovery halted')
        phase(2)
    if journal['phase'] < 3:
        replicas('statefulset', sts_name, ident['replicas'])
        wait_for(lambda: len(pods_for(journal['sts'])) == ident['replicas'] and
                 all(ready(p) for p in pods_for(journal['sts'])), 'etcd members did not recover')
        for i in range(ident['replicas']):
            verify(new, f'{sts_name}-{i}', True)
        phase(3)
    if journal['phase'] < 4:
        print('CA 重置：etcd 验证通过，恢复网关。', flush=True)
        replicas('deployment', gw_name, journal['gateway']['spec'].get('replicas', 1))
        expected = journal['gateway']['spec'].get('replicas', 1)
        wait_for(lambda: len(pods_for(journal['gateway'])) == expected and
                 all(ready(p) for p in pods_for(journal['gateway'])), 'gateway did not recover')
        phase(4)
    save(path, new)
    journal_path.unlink()
