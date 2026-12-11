#!/usr/bin/env python3
"""Explicit-context Kubernetes preflight/bootstrap for rendered secure etcd manifests."""
import argparse
import base64
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import yaml

from etcd_auth import AuthError, Client, bootstrap
from etcd_workload import wait_members


def run(args, check=True):
    result = subprocess.run(args, capture_output=True, text=True, encoding='utf-8')
    if check and result.returncode:
        raise RuntimeError('kubectl operation failed; check context, permissions and workload status')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['preflight', 'bootstrap'])
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--context', required=True)
    parser.add_argument('--endpoint', help='HTTPS endpoint for external etcd (no automatic port-forward)')
    args = parser.parse_args()
    docs = [d for d in yaml.safe_load_all(Path(args.manifest).read_text(encoding='utf-8')) if d]
    configs = [d for d in docs if d['kind'] == 'ConfigMap' and 'security.yaml' in d.get('data', {})]
    sets = [d for d in docs if d['kind'] == 'StatefulSet' and
            'etcd' in d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/name', '')]
    base = ['kubectl', '--context', args.context]
    if args.action == 'preflight':
        for sts in sets:
            result = run(base + ['-n', sts['metadata']['namespace'], 'get', 'statefulset',
                                 sts['metadata']['name'], '--ignore-not-found', '-o', 'json'])
            if result.stdout.strip():
                old = json.loads(result.stdout)
                before = old['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode', 'disabled')
                after = sts['metadata'].get('annotations', {}).get('gateway.mbox.local/etcd-security-mode', 'disabled')
                if before != after or after == 'prepare':
                    raise RuntimeError('existing etcd security mode change requires the per-member migration procedure')
    if not configs:
        return
    if len(configs) != 1:
        raise RuntimeError('expected exactly one security configuration')
    cfg = configs[0]
    sec = yaml.safe_load(cfg['data']['security.yaml'])
    if sec['mode'] != 'secure':
        raise RuntimeError('prepare is a manual migration stage, not a normal install/bootstrap mode')
    kube = base + ['-n', cfg['metadata']['namespace']]
    secrets = {}
    for name in ('ca_secret', 'root_secret', 'apisix_secret', 'server_tls_secret', 'peer_tls_secret'):
        data = json.loads(run(kube + ['get', 'secret', sec[name], '-o', 'json']).stdout)['data']
        secrets[name] = {k: base64.b64decode(v) for k, v in data.items()}
    for name, keys in [('ca_secret', ['ca.crt', 'apisix-ca-bundle.crt']), ('root_secret', ['password']),
                       ('apisix_secret', ['password']), ('server_tls_secret', ['tls.crt', 'tls.key']),
                       ('peer_tls_secret', ['tls.crt', 'tls.key'])]:
        if any(not secrets[name].get(key) for key in keys):
            raise RuntimeError('missing required Secret keys: ' + name)
    if secrets['root_secret']['password'] == secrets['apisix_secret']['password']:
        raise RuntimeError('root and APISIX passwords must differ')
    if args.action == 'preflight':
        # A fresh installation must use the exact image whose CA bundle was inspected.
        for gw in (d for d in docs if d['kind'] == 'Deployment' and any(
                c['name'] == 'apisix' for c in d['spec']['template']['spec']['containers'])):
            result = run(base + ['-n', gw['metadata']['namespace'], 'get', 'configmap',
                         gw['metadata']['name'] + '-security-image', '--ignore-not-found', '-o', 'json'])
            if result.stdout.strip():
                binding = json.loads(result.stdout)['data']
                container = next(c for c in gw['spec']['template']['spec']['containers'] if c['name'] == 'apisix')
                if container['image'] not in (binding['requested_image'], binding['pinned_image']):
                    raise RuntimeError('gateway image differs from initialized trust; review image upgrade before deployment')
                container['image'] = binding['pinned_image']
                Path(args.manifest).write_text(yaml.safe_dump_all(docs, sort_keys=False), encoding='utf-8')
        print('etcd Secret references and migration guard verified')
        return
    for sts in sets:
        wait_members(args.context, sts['metadata']['namespace'], sts['metadata']['name'])
    process = None
    with tempfile.TemporaryDirectory(prefix='mbox-etcd-ca-') as directory:
        ca = Path(directory) / 'ca.crt'
        ca.write_bytes(secrets['ca_secret']['ca.crt'])
        endpoint = args.endpoint
        try:
            if not endpoint:
                if len(sets) != 1:
                    raise RuntimeError('external etcd requires --endpoint')
                with socket.socket() as sock:
                    sock.bind(('127.0.0.1', 0))
                    port = sock.getsockname()[1]
                process = subprocess.Popen(kube + ['port-forward', '--address=127.0.0.1',
                    'pod/' + sets[0]['metadata']['name'] + '-0', f'{port}:2379'],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                endpoint = f'https://127.0.0.1:{port}'
                for _ in range(30):
                    if process.poll() is not None:
                        raise RuntimeError('etcd port-forward exited')
                    try:
                        Client(endpoint, ca).call('auth/status')
                        break
                    except AuthError:
                        # Authenticated clusters reject anonymous auth/status.
                        break
                    except OSError:
                        time.sleep(1)
                else:
                    raise RuntimeError('etcd HTTPS port-forward did not become available')
            if sets and sets[0]['spec']['template']['spec']['containers'][0].get('command') != ['/usr/local/bin/etcd']:
                # Bitnami initializes root itself. Do not race it with a second initializer.
                for _ in range(60):
                    try:
                        admin = Client(endpoint, ca)
                        admin.login('root', secrets['root_secret']['password'].decode())
                        if admin.call('auth/status').get('enabled'):
                            break
                    except (AuthError, OSError):
                        pass
                    time.sleep(1)
                else:
                    raise RuntimeError('Bitnami root initialization did not finish; do not reset existing credentials')
            bootstrap(endpoint, ca, secrets['root_secret']['password'].decode(),
                      secrets['apisix_secret']['password'].decode(), sec['user'])
            print('etcd authentication and APISIX account verified')
        finally:
            if process:
                process.terminate()
                process.wait(timeout=10)


if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, ValueError, OSError, KeyError) as exc:
        raise SystemExit(str(exc)) from None
