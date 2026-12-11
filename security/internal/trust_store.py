"""Recover the original public APISIX trust chain without accepting arbitrary CAs."""
import base64
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

import yaml

from prepare_etcd_security import certificates, kubectl, private_path, save


def original_bundle(data):
    merged = certificates(base64.b64decode(data['apisix-ca-bundle.crt']))
    ca = certificates(base64.b64decode(data['ca.crt']))
    if ca not in merged:
        raise ValueError('etcd CA is absent from the cluster trust bundle')
    return certificates(merged.replace(ca, b''))


def targets(manifest):
    docs = [d for d in yaml.safe_load_all(manifest) if d]
    sets = [d for d in docs if d['kind'] == 'StatefulSet' and any(
        c['name'] == 'etcd' for c in d['spec']['template']['spec']['containers'])]
    gateways = [d for d in docs if d['kind'] == 'Deployment' and any(
        c['name'] == 'apisix' for c in d['spec']['template']['spec']['containers'])]
    configs = [d for d in docs if d['kind'] == 'ConfigMap' and 'security.yaml' in d.get('data', {})]
    if len(sets) != 1 or len(gateways) != 1 or len(configs) != 1:
        raise ValueError('expected one managed etcd and APISIX; external etcd is not supported')
    return sets[0], gateways[0], yaml.safe_load(configs[0]['data']['security.yaml'])


def read_text(context, namespace, pod, path):
    if not path.startswith('/') or any(c in path for c in ('\n', '\r', '\x00')):
        raise ValueError('invalid APISIX trust file path')
    result = subprocess.run(['kubectl', '--context', context, '-n', namespace, 'exec', pod,
                             '-c', 'apisix', '--', 'cat', path], capture_output=True, text=True, encoding='utf-8')
    if result.returncode:
        raise RuntimeError('cannot read APISIX trust bundle; inspect gateway or provide apisix-trusted-ca.crt')
    return result.stdout


def ensure_trust(path, state, manifest, context, environment, online, call=kubectl, read=read_text, new=False):
    binding = state / 'trust-context.json'
    if path.is_symlink() or binding.is_symlink():
        raise ValueError('trust files must not be symlinks')
    if binding.exists():
        private_path(binding)
        info = json.loads(binding.read_text(encoding='utf-8'))
        if info['context'] != context or info['environment'] != environment:
            raise ValueError('fixed credential directory belongs to another environment/context')
        if online and info['cluster_uid'] != call(context, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']:
            raise ValueError('context points to a different cluster')
        if not path.exists() and not material_exists(state):
            raise ValueError('recorded trust materials are missing; restore them before initialization')
        if new and info.get('requested_image'):
            _, gateway, _ = targets(manifest)
            image = next(c['image'] for c in gateway['spec']['template']['spec']['containers'] if c['name'] == 'apisix')
            if image not in (info['requested_image'], info['pinned_image']):
                raise ValueError('new environment image differs from prepared trust')
    if path.exists() and not (new and not material_exists(state)):
        private_path(path)
        return certificates(path.read_bytes())
    material = state / 'material.json'
    if material.exists():
        private_path(material)
        old = json.loads(material.read_text(encoding='utf-8'))
        if old['identity']['context'] != context or old['identity']['environment'] != environment:
            raise ValueError('fixed credential directory belongs to another environment/context')
        data = {k: base64.b64encode(old[k].encode()).decode() for k in ('ca.crt', 'apisix-ca-bundle.crt')}
        return original_bundle(data)  # local check does not need to write or access Kubernetes
    if not online:
        raise ValueError('no local trust bundle; run init-security.sh online, or place the original public bundle at ' + str(path))
    _, gateway, sec = targets(manifest)
    ns = gateway['metadata']['namespace']
    uid = call(context, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    image_info = {}
    ca = None if new else call(context, ['-n', ns, 'get', 'secret', sec['ca_secret'], '--ignore-not-found', '-o', 'json'])
    if new:
        from new_environment import image_trust
        trust, image_info = image_trust(manifest, context, call, read)
        if path.exists():
            private_path(path)
            trust = certificates(trust + certificates(path.read_bytes()))
        # Persist immutable image binding for installation, without any private material.
        pin = {'apiVersion': 'v1', 'kind': 'ConfigMap',
               'metadata': {'name': gateway['metadata']['name'] + '-security-image', 'namespace': ns},
               'data': image_info}
        old = call(context, ['-n', ns, 'get', 'configmap', pin['metadata']['name'], '--ignore-not-found', '-o', 'json'])
        if old and old.get('data') != image_info:
            raise ValueError('gateway image changed since initialization; refusing trust replacement')
        if not old:
            call(context, ['create', '-f', '-', '-o', 'json'], pin)
    elif ca:
        trust = original_bundle(ca['data'])
    else:
        deployment = call(context, ['-n', ns, 'get', 'deployment', gateway['metadata']['name'], '-o', 'json'])
        selector = ','.join(k + '=' + v for k, v in deployment['spec']['selector']['matchLabels'].items())
        pods = call(context, ['-n', ns, 'get', 'pods', '-l', selector, '-o', 'json'])['items']
        pods = [p for p in pods if not p['metadata'].get('deletionTimestamp') and any(
            c.get('type') == 'Ready' and c.get('status') == 'True' for c in p.get('status', {}).get('conditions', []))]
        if not pods:
            raise ValueError('existing gateway has no Ready Pod; restore its effective trust configuration before continuing')
        pod = pods[0]['metadata']['name']
        # Read effective nginx configuration, not a guessed OS trust path.
        nginx = read(context, ns, pod, '/usr/local/apisix/conf/nginx.conf')
        # APISIX renders apisix.ssl.ssl_trusted_certificate as lua_ssl_trusted_certificate.
        paths = {m.strip('"\'') for m in re.findall(r'^\s*lua_ssl_trusted_certificate\s+([^;\s]+)\s*;', nginx, re.M)}
        if not paths:
            paths = {m.strip('"\'') for m in re.findall(r'^\s*ssl_trusted_certificate\s+([^;\s]+)\s*;', nginx, re.M)}
        if len(paths) != 1:
            raise ValueError('cannot identify a unique active APISIX trust file; provide original apisix-trusted-ca.crt')
        trust = certificates(read(context, ns, pod, paths.pop()).encode())
    if not uid:
        raise ValueError('missing cluster identity')
    # Binding is written first so a crash cannot leave an unbound auto-imported bundle.
    save(binding, dict(context=context, environment=environment, cluster_uid=uid, **image_info))
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            private_path(temporary)
            stream.write(trust)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return trust


def refresh_gateway_image(manifest, material, trust, state, call=kubectl, probe=None):
    """Verify the replacement image before advancing the deployment's trusted digest."""
    from detect_security import detect, verify_secrets
    from new_environment import image_trust

    ident = material['identity']
    context = ident['context']
    if detect(manifest, context, state, call) != 'secure':
        raise ValueError('gateway image refresh requires an existing secure etcd deployment')
    verify_secrets(material, call)
    validated_probe = probe if probe is not None else image_trust

    _, gateway, _ = targets(manifest)
    namespace = gateway['metadata']['namespace']
    name = gateway['metadata']['name'] + '-security-image'
    binding = state / 'trust-context.json'
    identity = dict(context=context, environment=ident['environment'],
                    cluster_uid=material['cluster_uid'])
    local_record = {}
    if binding.exists() or binding.is_symlink():
        private_path(binding)
        local_record = json.loads(binding.read_text(encoding='utf-8'))
        if any(local_record.get(key) != value for key, value in identity.items()):
            raise ValueError('image trust record belongs to another cluster/environment')

    old_pin = call(context, ['-n', namespace, 'get', 'configmap', name,
                             '--ignore-not-found', '-o', 'json'])
    image_bundle, image_info = validated_probe(manifest, context, call)
    def cert_set(bundle):
        return set(re.findall(br'-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----',
                              certificates(bundle), re.DOTALL))

    if cert_set(image_bundle) != cert_set(trust):
        raise ValueError('the replacement image trust bundle differs; use a reviewed CA migration')

    if old_pin:
        live_info = old_pin.get('data')
        recorded = {key: local_record[key] for key in image_info if key in local_record}
        if live_info != image_info:
            if live_info != recorded:
                raise ValueError('the existing image pin differs from local trust records; inspect before retrying')
            if not old_pin['metadata'].get('resourceVersion'):
                raise ValueError('image pin update requires the ConfigMap resource version')
            call(context, ['replace', '-f', '-', '-o', 'json'], {**old_pin, 'data': image_info})
    else:
        if any(key in local_record for key in image_info):
            raise ValueError('the cluster image pin is missing; restore it before refreshing')
        call(context, ['create', '-f', '-', '-o', 'json'],
             {'apiVersion': 'v1', 'kind': 'ConfigMap',
              'metadata': {'name': name, 'namespace': namespace}, 'data': image_info})
    # Retry after a local write failure can confirm the already-published ConfigMap.
    save(binding, {**identity, **image_info})
    return image_info['pinned_image']


def material_exists(state):
    return (state / 'material.json').exists()
