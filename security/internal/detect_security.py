"""Read-only detection; absence, errors and interrupted migrations are distinct states."""
from prepare_etcd_security import kubectl, secret_objects
from trust_store import targets
import yaml


def detect(manifest, context, directory, call=kubectl):
    sts, gateway, sec = targets(manifest)
    if sec['mode'] != 'secure':
        raise ValueError('init-security.sh requires target mode: secure')
    ns = sts['metadata']['namespace']
    pending = (directory / 'upgrade.json').exists()
    prefixes = [f"{claim['metadata']['name']}-{sts['metadata']['name']}-"
                for claim in sts['spec'].get('volumeClaimTemplates', [])]
    expected_pvs = {d['metadata']['name'] for d in yaml.safe_load_all(manifest)
                    if d and d.get('kind') == 'PersistentVolume'}
    # PVs survive namespace/PVC deletion. Always inspect them before declaring a new cluster.
    def retained_pvs():
        for pv in call(context, ['get', 'pv', '-o', 'json']).get('items', []):
            ref = pv.get('spec', {}).get('claimRef', {})
            if (pv['metadata']['name'] in expected_pvs or
                (ref.get('namespace') == ns and any(ref.get('name', '').startswith(p) for p in prefixes))):
                raise ValueError('retained etcd PV found; recover the original data before initialization')
    namespace = call(context, ['get', 'namespace', ns, '--ignore-not-found', '-o', 'json'])
    if not namespace:
        if pending:
            raise ValueError('migration namespace disappeared; refusing to treat it as a new environment')
        retained_pvs()
        return 'new'
    def get(kind, name):
        return call(context, ['-n', ns, 'get', kind, name, '--ignore-not-found', '-o', 'json'])
    live = get('statefulset', sts['metadata']['name'])
    gw = get('deployment', gateway['metadata']['name'])
    if not live:
        if gw or pending:
            raise ValueError('incomplete environment: gateway or migration journal exists without etcd')
        # Retained data must not be silently initialized as a fresh cluster.
        prefixes = [f"{claim['metadata']['name']}-{sts['metadata']['name']}-"
                    for claim in sts['spec'].get('volumeClaimTemplates', [])]
        claims = call(context, ['-n', ns, 'get', 'pvc', '-o', 'json']).get('items', [])
        if any(pvc['metadata']['name'].startswith(prefix) for pvc in claims for prefix in prefixes):
            raise ValueError('retained etcd PVC found; recover the original deployment before initializing')
        retained_pvs()
        return 'new'
    if not gw:
        raise ValueError('etcd exists without its gateway; restore the deployment before initialization')
    mode = live['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode', 'disabled')
    if pending:
        return 'upgrade'
    if mode == 'secure':
        return 'secure'
    if mode == 'disabled':
        return 'upgrade'
    raise ValueError('partial security migration has no recovery journal; manual recovery required')


def verify_secrets(material, call=kubectl):
    ident = material['identity']
    uid = call(ident['context'], ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    if uid != material.get('cluster_uid'):
        raise ValueError('local materials are not bound to this cluster')
    for expected in secret_objects(material):
        actual = call(ident['context'], ['-n', ident['namespace'], 'get', 'secret',
                      expected['metadata']['name'], '-o', 'json'])
        if actual.get('type') != expected['type'] or actual.get('data') != expected['data']:
            raise ValueError('secured environment Secret differs from local materials; no changes performed')
