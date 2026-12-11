"""Isolated, bounded cluster probes for first-time installation (no Docker dependency)."""
import contextlib
import base64
import copy
import json
import re
import time
import uuid
from pathlib import PurePosixPath

import yaml
from prepare_etcd_security import kubectl, certificates
from trust_store import targets, read_text


@contextlib.contextmanager
def probe(context, namespace, spec, call=kubectl):
    name = 'mbox-security-probe-' + uuid.uuid4().hex[:12]
    body = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': namespace},
            'spec': dict(spec, restartPolicy='Never', automountServiceAccountToken=False,
                         activeDeadlineSeconds=180)}
    try:
        call(context, ['create', '-f', '-', '-o', 'json'], body)
        deadline = time.monotonic() + 150
        while True:
            live = call(context, ['-n', namespace, 'get', 'pod', name, '-o', 'json'])
            needs_ready = any('readinessProbe' in c for c in spec['containers'])
            ready = any(c.get('type') == 'Ready' and c.get('status') == 'True'
                        for c in live.get('status', {}).get('conditions', []))
            if live.get('status', {}).get('phase') == 'Running' and (ready or not needs_ready):
                break
            if live.get('status', {}).get('phase') in ('Failed', 'Succeeded') or time.monotonic() > deadline:
                raise RuntimeError('security probe failed or timed out; check image pull, scheduling and permissions')
            time.sleep(2)
        yield name, live
    finally:
        call(context, ['-n', namespace, 'delete', 'pod', name, '--ignore-not-found', '--wait=true', '--timeout=60s', '-o', 'json'])


def namespace(context, name, call):
    if not call(context, ['get', 'namespace', name, '--ignore-not-found', '-o', 'json']):
        call(context, ['create', '-f', '-', '-o', 'json'],
             {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {'name': name}})


def digest_image(requested, image_id):
    match = re.search(r'@(sha256:[0-9a-f]{64})$', image_id)
    if not match:
        raise ValueError('runtime did not report a pullable gateway manifest digest; refusing ambiguous image ID')
    repo = requested.split('@')[0]
    if ':' in repo.rsplit('/', 1)[-1]:
        repo = repo.rsplit(':', 1)[0]
    return repo + '@' + match.group(1)


def mounted_ca(path, pod, docs, context, ns, call):
    """Read only the public CA key selected by the effective container mount."""
    if not path.startswith('/') or '..' in PurePosixPath(path).parts:
        raise ValueError('invalid custom CA path')
    container = next(c for c in pod['containers'] if c['name'] == 'apisix')
    mounts = [m for m in container.get('volumeMounts', [])
              if path == m['mountPath'] or path.startswith(m['mountPath'].rstrip('/') + '/')]
    if not mounts:
        return None  # File is supplied by the image itself.
    mounts.sort(key=lambda m: len(m['mountPath']), reverse=True)
    mount = mounts[0]
    if len(mounts) > 1 and mounts[1]['mountPath'] == mount['mountPath']:
        raise ValueError('ambiguous custom CA mount')
    if mount.get('subPathExpr'):
        raise ValueError('custom CA subPathExpr requires an explicit resolved path')
    relative = path[len(mount['mountPath']):].lstrip('/')
    relative = str(PurePosixPath(mount['subPath']) / relative) if mount.get('subPath') else relative
    volume = next(v for v in pod.get('volumes', []) if v['name'] == mount['name'])
    sources = volume.get('projected', {}).get('sources', [volume])
    matches = []
    for source in sources:
        for kind, field in (('Secret', 'secret'), ('ConfigMap', 'configMap')):
            if field not in source:
                continue
            ref = source[field]
            key = relative
            if 'items' in ref:
                keys = [item['key'] for item in ref['items'] if item['path'] == relative]
                if not keys:
                    continue
                if len(keys) != 1:
                    raise ValueError('ambiguous custom CA key mapping')
                key = keys[0]
            name = ref.get('secretName') or ref.get('name')
            live = call(context, ['-n', ns, 'get', kind.lower(), name, '--ignore-not-found', '-o', 'json'])
            planned = [d for d in docs if d.get('kind') == kind and d['metadata']['name'] == name
                       and d['metadata'].get('namespace', ns) == ns]
            def content(obj):
                if kind == 'Secret':
                    if key in obj.get('stringData', {}): return obj['stringData'][key].encode()
                    if key in obj.get('data', {}): return base64.b64decode(obj['data'][key], validate=True)
                else:
                    if key in obj.get('data', {}): return obj['data'][key].encode()
                    if key in obj.get('binaryData', {}): return base64.b64decode(obj['binaryData'][key], validate=True)
                return None
            if len(planned) > 1:
                raise ValueError('ambiguous custom CA resource')
            desired = content(planned[0]) if planned else None
            actual = content(live) if live else None
            if live and planned and actual != desired:
                raise ValueError('custom CA resource differs from deployment manifest')
            value = actual if live else desired
            if value is not None:
                matches.append(certificates(value))
    if len(matches) != 1:
        raise ValueError('custom CA mount is missing, unsupported or ambiguous; no image fallback')
    return matches[0]


def check_pv_candidates(sts, context, static, call):
    """Never assume dynamic provisioning when an existing volume can be reused."""
    pvs = call(context, ['get', 'pv', '-o', 'json'])['items']
    classes = None
    for claim in sts['spec'].get('volumeClaimTemplates', []):
        spec = claim.get('spec', {})
        if spec.get('volumeName'):
            raise ValueError('explicit etcd volumeName requires data recovery/review')
        storage_class = spec.get('storageClassName')
        if storage_class is None:
            classes = classes if classes is not None else call(context, ['get', 'storageclass', '-o', 'json'])['items']
            defaults = [c['metadata']['name'] for c in classes if any(
                c['metadata'].get('annotations', {}).get(k) == 'true' for k in
                ('storageclass.kubernetes.io/is-default-class', 'storageclass.beta.kubernetes.io/is-default-class'))]
            if len(defaults) > 1:
                raise ValueError('ambiguous default StorageClass; configure an explicit class')
            storage_class = defaults[0] if defaults else ''
        for pv in pvs:
            ps = pv['spec']
            if ps.get('storageClassName', '') != storage_class:
                continue
            if ps.get('claimRef') and pv.get('status', {}).get('phase') == 'Bound':
                continue
            if ps.get('volumeMode', 'Filesystem') != spec.get('volumeMode', 'Filesystem'):
                continue
            if not set(spec.get('accessModes', [])) <= set(ps.get('accessModes', [])):
                continue
            # Conservative: do not use capacity/selector to declare retained data safe.
            raise ValueError('existing PV may be reused by etcd PVC; review retained data before initialization: ' + pv['metadata']['name'])
        if not static:
            if not storage_class or spec.get('selector'):
                raise ValueError('no verified dynamic StorageClass for etcd PVC')
            classes = classes if classes is not None else call(context, ['get', 'storageclass', '-o', 'json'])['items']
            sc = next((c for c in classes if c['metadata']['name'] == storage_class), None)
            if not sc or sc.get('provisioner') in (None, '', 'kubernetes.io/no-provisioner'):
                raise ValueError('etcd StorageClass does not support verified dynamic provisioning')


def image_trust(manifest, context, call=kubectl, read=read_text):
    _, gateway, _ = targets(manifest)
    ns = gateway['metadata']['namespace']
    namespace(context, ns, call)
    pod = gateway['spec']['template']['spec']
    image = next(c['image'] for c in pod['containers'] if c['name'] == 'apisix')
    spec = {'containers': [{'name': 'apisix', 'image': image, 'imagePullPolicy': 'Always',
                           'command': ['/bin/sh', '-c', 'set -e; apisix init; touch /tmp/trust-ready; sleep 170'],
                           'readinessProbe': {'exec': {'command': ['test', '-f', '/tmp/trust-ready']}, 'periodSeconds': 1}}],
            'imagePullSecrets': copy.deepcopy(pod.get('imagePullSecrets', []))}
    # No original volumes/env: the probe never receives etcd data, tokens or private keys.
    with probe(context, ns, spec, call) as (name, live):
        status = next(c for c in live['status']['containerStatuses'] if c['name'] == 'apisix')
        pinned = digest_image(image, status['imageID'])
        nginx = read(context, ns, name, '/usr/local/apisix/conf/nginx.conf')
        paths = {p.strip('\"\'') for p in re.findall(r'^\s*lua_ssl_trusted_certificate\s+([^;\s]+)\s*;', nginx, re.M)}
        if len(paths) != 1:
            raise ValueError('target image has no identifiable default CA bundle; cannot initialize safely')
        trust = certificates(read(context, ns, name, paths.pop()).encode())
        custom = {d.get('metadata', {}).get('annotations', {}).get('gateway.mbox.local/original-trust-path')
                  for d in yaml.safe_load_all(manifest) if d and d.get('kind') == 'ConfigMap'} - {None}
        for extra in sorted(custom):
            if extra != 'system':
                mounted = mounted_ca(extra, pod, [d for d in yaml.safe_load_all(manifest) if d], context, ns, call)
                trust = certificates(trust + (mounted if mounted is not None else certificates(read(context, ns, name, extra).encode())))
    return trust, {'requested_image': image, 'pinned_image': pinned}


def check_storage(manifest, context, call=kubectl, read=read_text):
    sts, gateway, _ = targets(manifest)
    docs = [d for d in yaml.safe_load_all(manifest) if d]
    paths = []
    for pv in (d for d in docs if d.get('kind') == 'PersistentVolume'):
        source = pv['spec'].get('hostPath') or pv['spec'].get('local')
        if not source:
            raise ValueError('static etcd storage cannot be inspected automatically; restore or review storage first')
        paths.append(source['path'])
    for v in sts['spec']['template']['spec'].get('volumes', []):
        if 'hostPath' in v:
            paths.append(v['hostPath']['path'])
        if 'persistentVolumeClaim' in v:
            raise ValueError('pre-existing data claim is not a blank installation')
    check_pv_candidates(sts, context, bool(paths), call)
    if not paths:
        if not sts['spec'].get('volumeClaimTemplates'):
            raise ValueError('cannot identify etcd persistent storage')
        # The actual/default class and existing candidate PVs have been checked.
        return
    for path in paths:
        if not path.startswith('/') or '..' in PurePosixPath(path).parts or path == '/':
            raise ValueError('invalid etcd data directory')
    # Inspect every cluster node, not just nodes already labelled by install.sh.
    nodes = call(context, ['get', 'nodes', '-o', 'json'])['items']
    if not nodes:
        raise ValueError('cannot inspect etcd storage: no cluster nodes')
    ns = gateway['metadata']['namespace']
    namespace(context, ns, call)
    pod = gateway['spec']['template']['spec']
    image = next(c['image'] for c in pod['containers'] if c['name'] == 'apisix')
    for node in nodes:
        # Read-only host filesystem inspection. No writes or data cleanup are permitted.
        spec = {'nodeName': node['metadata']['name'], 'tolerations': [{'operator': 'Exists'}],
                'imagePullSecrets': copy.deepcopy(pod.get('imagePullSecrets', [])),
                'volumes': [{'name': 'host', 'hostPath': {'path': '/', 'type': 'Directory'}}],
                'containers': [{'name': 'apisix', 'image': image, 'command': ['/bin/sh', '-c',
                    'set -efu; for p do t="/host$p"; '
                    'r=$(readlink -m "$t"); [ "$r" = "$t" ] || exit 41; '
                    'a=/host; oldifs=$IFS; IFS=/; for part in $p; do '
                    '[ -n "$part" ] || continue; [ -d "$a" ] && [ -r "$a" ] && [ -x "$a" ] || exit 42; '
                    'a="$a/$part"; [ ! -L "$a" ] || exit 41; [ -e "$a" ] || break; done; IFS=$oldifs; '
                    'if [ -e "$t" ]; then [ -d "$t" ] && [ -r "$t" ] && [ -x "$t" ] || exit 42; '
                    'entries=$(find "$t" -mindepth 1 -maxdepth 1 -print -quit) || exit 42; '
                    '[ -z "$entries" ] || exit 43; fi; '
                    'done; echo checked > /tmp/storage-check; sleep 170', 'check'] + sorted(set(paths)),
                    'readinessProbe': {'exec': {'command': ['test', '-f', '/tmp/storage-check']}, 'periodSeconds': 1},
                    'volumeMounts': [{'name': 'host', 'mountPath': '/host', 'readOnly': True}],
                    'securityContext': {'runAsUser': 0, 'allowPrivilegeEscalation': False,
                                        'capabilities': {'drop': ['ALL']}}}]}
        with probe(context, ns, spec, call) as (name, _):
            if read(context, ns, name, '/tmp/storage-check').strip() != 'checked':
                raise ValueError('etcd data directory is not confirmed empty on ' + node['metadata']['name'])
