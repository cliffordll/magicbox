"""Opt-in manifest changes for staged etcd TLS migration (no secret values)."""
import copy
import re

import yaml


def close_management_proxy(pod, cfg):
    """Remove the legacy credential injector without touching shared Secrets."""
    token = 'MBOX_LIFECYCLE_ADMIN_TOKEN'
    for container in pod.get('containers', []):
        container['env'] = [e for e in container.get('env', []) if e['name'] != token]
    nginx = cfg.setdefault('nginx_config', {})
    nginx['envs'] = [e for e in nginx.get('envs', []) if e != token]
    key = 'http_server_configuration_snippet'
    snippet = nginx.get(key, '')
    snippet = re.sub(r'set_by_lua_block\s+\$mbox_lifecycle_token\s*\{[^{}]*\}\s*', '', snippet)
    denies = ['location = /internal { return 404; }', 'location ^~ /internal/ { return 404; }',
              'location = /v1/agents { return 404; }', 'location ^~ /v1/agents/ { return 404; }']
    for deny in denies:
        pattern = r'\s+'.join(re.escape(part) for part in deny.split())
        snippet = re.sub(pattern, '', snippet)
    # An existing custom management location needs explicit review, not duplicate Nginx locations.
    if re.search(r'location\s+(?:(?:=|\^~|~\*?)\s+)?[\"\']?/(?:internal|v1/agents)', snippet):
        raise ValueError('custom management Nginx location must be removed before migration')
    nginx[key] = '\n'.join(denies) + '\n' + snippet.lstrip()
    if token in yaml.safe_dump([pod, cfg]) or '$mbox_lifecycle_token' in yaml.safe_dump(cfg):
        raise ValueError('unrecognized legacy management token reference; remove gateway reference before migration')


def settings(value):
    value = dict(value or {})
    mode = value.get('mode', 'disabled')
    if mode not in ('disabled', 'prepare', 'tls', 'secure'):
        raise ValueError('etcd security mode must be disabled, prepare, tls or secure')
    value['mode'] = mode
    if mode == 'disabled':
        return value
    defaults = {'ca_secret': 'mboxgw-etcd-ca', 'server_tls_secret': 'mboxgw-etcd-server-tls',
                'peer_tls_secret': 'mboxgw-etcd-peer-tls', 'apisix_secret': 'mboxgw-etcd-apisix',
                'root_secret': 'mboxgw-etcd-root'}
    for key, default in defaults.items():
        value.setdefault(key, default)
    for key in ('ca_secret', 'server_tls_secret', 'peer_tls_secret', 'apisix_secret', 'root_secret'):
        if not re.fullmatch(r'[a-z0-9][a-z0-9.-]*', value.get(key, '')):
            raise ValueError('etcd security requires a valid Secret name: ' + key)
    if len({value[k] for k in ('ca_secret', 'server_tls_secret', 'peer_tls_secret',
                               'apisix_secret', 'root_secret')}) != 5:
        raise ValueError('CA, TLS and account Secrets must be separate')
    value.setdefault('user', 'mbox-apisix')
    if not re.fullmatch(r'[a-z][a-z0-9_-]*', value['user']) or value['user'] == 'root':
        raise ValueError('APISIX must use a non-root account')
    return value


def env(container, name, value=None, secret=None):
    container['env'] = [e for e in container.get('env', []) if e['name'] != name]
    item = {'name': name}
    if secret:
        item['valueFrom'] = {'secretKeyRef': {'name': secret, 'key': 'password'}}
    else:
        item['value'] = value
    container['env'].append(item)


def mount(pod, container, name, secret, path, keys):
    pod.setdefault('volumes', []).append({'name': name, 'secret': {
        'secretName': secret, 'items': [{'key': k, 'path': k} for k in keys]}})
    container.setdefault('volumeMounts', []).append({'name': name, 'mountPath': path,
                                                    'readOnly': True})


def apply(manifest, config):
    sec = settings(config)
    if sec['mode'] == 'disabled':
        return manifest
    secure = sec['mode'] == 'secure'
    transport = sec['mode'] in ('tls', 'secure')
    docs = list(yaml.safe_load_all(manifest))
    docs = [d for d in docs if d]
    # The dependency's hook uses old endpoints/credentials and a non-allowlisted Pod.
    # Backups must be performed explicitly through the controlled admin channel.
    docs = [d for d in docs if not (d['kind'] == 'Job' and
        d['metadata'].get('labels', {}).get('app.kubernetes.io/component') == 'etcd-pre-upgrade-job')]
    if any(d['kind'] in ('Job', 'CronJob') and
           d['metadata'].get('labels', {}).get('app.kubernetes.io/name') == 'etcd' for d in docs):
        raise ValueError('custom etcd jobs require an explicit TLS/account migration')
    sets = [d for d in docs if d['kind'] == 'StatefulSet' and
            'etcd' in d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/name', '')]
    gateways = [d for d in docs if d['kind'] == 'Deployment' and
                d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/name') == 'apisix']
    if len(gateways) != 1 or len(sets) > 1:
        raise ValueError('expected one APISIX Deployment and at most one etcd StatefulSet')
    docs.append({'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {
        'name': gateways[0]['metadata']['name'] + '-etcd-security',
        'namespace': gateways[0]['metadata']['namespace']},
        'data': {'security.yaml': yaml.safe_dump(sec)}})
    for sts in sets:
        sts.setdefault('metadata', {}).setdefault('annotations', {})['gateway.mbox.local/etcd-security-mode'] = sec['mode']
        # Never roll all members automatically while persisted peer URLs are changing.
        sts['spec']['updateStrategy'] = {'type': 'OnDelete'}
        pod = sts['spec']['template']['spec']
        container = next(c for c in pod['containers'] if c['name'] == 'etcd')
        mount(pod, container, 'mbox-etcd-ca', sec['ca_secret'], '/mbox-etcd/ca', ['ca.crt'])
        mount(pod, container, 'mbox-etcd-server', sec['server_tls_secret'], '/mbox-etcd/server', ['tls.crt', 'tls.key'])
        mount(pod, container, 'mbox-etcd-peer', sec['peer_tls_secret'], '/mbox-etcd/peer', ['tls.crt', 'tls.key'])
        flags = {
            'cert-file': '/mbox-etcd/server/tls.crt', 'key-file': '/mbox-etcd/server/tls.key',
            # Do not set trusted-ca-file: it can imply client cert authentication.
            'client-cert-auth': 'false',
            'peer-cert-file': '/mbox-etcd/peer/tls.crt', 'peer-key-file': '/mbox-etcd/peer/tls.key',
            'peer-trusted-ca-file': '/mbox-etcd/ca/ca.crt', 'peer-client-cert-auth': 'true',
            'listen-metrics-urls': 'http://0.0.0.0:2381',
        }
        direct = container.get('command') == ['/usr/local/bin/etcd']
        if direct:
            args = container['args']
            args[:] = [a for a in args if not any(a.startswith('--' + k + '=') for k in flags)]
            if transport:
                args[:] = [a.replace('http://', 'https://') for a in args]
            args += ['--' + k + '=' + v for k, v in flags.items()]
        else:
            # Bitnami 12.0.18 startup manages root; never expose this account to APISIX.
            if secure:
                env(container, 'ETCD_ROOT_PASSWORD', secret=sec['root_secret'])
                env(container, 'ALLOW_NONE_AUTHENTICATION', 'no')
                container['env'] = [e for e in container['env'] if e['name'] != 'ETCD_ROOT_PASSWORD_FILE']
            if transport:
                for entry in container['env']:
                    if entry['name'] in ('ETCD_ADVERTISE_CLIENT_URLS', 'ETCD_LISTEN_CLIENT_URLS',
                                         'ETCD_INITIAL_ADVERTISE_PEER_URLS', 'ETCD_LISTEN_PEER_URLS',
                                         'ETCD_INITIAL_CLUSTER'):
                        entry['value'] = entry['value'].replace('http://', 'https://')
            for key, value in flags.items():
                env(container, 'ETCD_' + key.upper().replace('-', '_'), value)
            # Reject client-cert auth accidentally inherited from user values.
            container['env'] = [e for e in container['env'] if e['name'] not in
                                ('ETCD_TRUSTED_CA_FILE', 'ETCD_AUTO_TLS', 'ETCD_PEER_AUTO_TLS')]
        # 3.6 requires credentials for Maintenance/Status. Use the separate health
        # listener instead; no Service exposes it and the ingress policy denies Pods.
        probe = {'httpGet': {'path': '/health', 'port': 2381, 'scheme': 'HTTP'}, 'periodSeconds': 5,
                 'timeoutSeconds': 4, 'failureThreshold': 6}
        container['readinessProbe'] = copy.deepcopy(probe)
        container['livenessProbe'] = copy.deepcopy(probe)
        container['livenessProbe']['httpGet']['path'] = '/health?serializable=true'
        container['startupProbe'] = dict(copy.deepcopy(probe), failureThreshold=60)
    if secure:
        gateway = gateways[0]
        pod = gateway['spec']['template']['spec']
        container = next(c for c in pod['containers'] if c['name'] == 'apisix')
        container['env'] = [e for e in container.get('env', []) if e['name'] not in
                            ('APISIX_ETCD_PASSWORD', 'MBOX_ETCD_PASSWORD')]
        # A chart-generated root volume must never be mounted in the gateway.
        root_volumes = {v['name'] for v in pod.get('volumes', [])
                        if v.get('secret', {}).get('secretName') == sec['root_secret']}
        if root_volumes or any(e.get('valueFrom', {}).get('secretKeyRef', {}).get('name') == sec['root_secret']
                               for e in container.get('env', [])):
            raise ValueError('gateway must not mount or receive the root Secret')
        env(container, 'MBOX_ETCD_PASSWORD', secret=sec['apisix_secret'])
        mount(pod, container, 'mbox-etcd-ca', sec['ca_secret'], '/mbox-etcd/ca', ['apisix-ca-bundle.crt'])
        configmaps = [d for d in docs if d['kind'] == 'ConfigMap' and 'config.yaml' in d.get('data', {})]
        changed = 0
        for cm in configmaps:
            cfg = yaml.safe_load(cm['data']['config.yaml'])
            etcd = cfg.get('deployment', {}).get('etcd')
            if not etcd:
                continue
            if etcd.get('prefix') != '/apisix':
                raise ValueError('this bootstrap supports the /apisix prefix only')
            if any(etcd.get('tls', {}).get(key) for key in ('cert', 'key')):
                raise ValueError('remove old APISIX etcd client-certificate settings before using password authentication')
            etcd['host'] = [h.replace('http://', 'https://') for h in etcd['host']]
            if not all(h.startswith('https://') for h in etcd['host']):
                raise ValueError('all etcd endpoints must use HTTPS')
            etcd.update(user=sec['user'], password='${{MBOX_ETCD_PASSWORD}}', tls={'verify': True})
            nginx = cfg.setdefault('nginx_config', {})
            close_management_proxy(pod, cfg)
            ssl = cfg.setdefault('apisix', {}).setdefault('ssl', {})
            previous = ssl.get('ssl_trusted_certificate')
            if previous and previous != '/mbox-etcd/ca/apisix-ca-bundle.crt':
                cm.setdefault('metadata', {}).setdefault('annotations', {})['gateway.mbox.local/original-trust-path'] = previous
            ssl['ssl_trusted_certificate'] = '/mbox-etcd/ca/apisix-ca-bundle.crt'
            if 'MBOX_ETCD_PASSWORD' not in nginx.setdefault('envs', []):
                nginx['envs'].append('MBOX_ETCD_PASSWORD')
            cm['data']['config.yaml'] = yaml.safe_dump(cfg, sort_keys=False)
            changed += 1
        if changed != 1:
            raise ValueError('expected exactly one APISIX etcd config')
    return yaml.safe_dump_all(docs, sort_keys=False, allow_unicode=True)
