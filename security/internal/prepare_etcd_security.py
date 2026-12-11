#!/usr/bin/env python3
"""Prepare an environment-local etcd CA and credentials; never overwrite cluster Secrets."""
import argparse
import base64
import csv
import datetime as dt
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import stat
import subprocess
import tempfile

try:
    import yaml
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
except ImportError:
    raise SystemExit('Install preparation dependencies: python3 -m pip install -r security/internal/requirements.txt') from None

from etcd_security import settings

REPO = Path(__file__).resolve().parents[2]
PEM = serialization.Encoding.PEM


def certificates(data):
    if b'PRIVATE KEY' in data:
        raise ValueError('trust bundle must contain public certificates only')
    certs = x509.load_pem_x509_certificates(data)
    if not certs:
        raise ValueError('trust bundle is empty')
    return b''.join(c.public_bytes(PEM) for c in certs)


def identity(manifest, environment, context, trust):
    docs = [d for d in yaml.safe_load_all(manifest) if d]
    configs = [d for d in docs if d['kind'] == 'ConfigMap' and 'security.yaml' in d.get('data', {})]
    sets = [d for d in docs if d['kind'] == 'StatefulSet' and
            'etcd' in d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/name', '')]
    if len(configs) != 1 or len(sets) != 1:
        raise ValueError('render security-enabled manifests first; external etcd needs its own PKI procedure')
    sec = settings(yaml.safe_load(configs[0]['data']['security.yaml']))
    if sec['mode'] == 'disabled':
        raise ValueError('security is disabled')
    sec.pop('mode')  # prepare/tls/secure reuse exactly the same materials.
    sts = sets[0]
    ns = sts['metadata']['namespace']
    if ns != configs[0]['metadata']['namespace']:
        raise ValueError('security configuration and etcd must share a namespace')
    replicas = sts['spec'].get('replicas', 1)
    if not isinstance(replicas, int) or not 1 <= replicas <= 9:
        raise ValueError('expected 1..9 static etcd members')
    name, headless = sts['metadata']['name'], sts['spec']['serviceName']
    container = next(c for c in sts['spec']['template']['spec']['containers'] if c['name'] == 'etcd')
    texts = list(container.get('args', [])) + [e.get('value', '') for e in container.get('env', [])]
    # Include the actual APISIX endpoint, including any short Service names.
    for doc in docs:
        if doc['kind'] == 'ConfigMap' and 'config.yaml' in doc.get('data', {}):
            cfg = yaml.safe_load(doc['data']['config.yaml'])
            texts += cfg.get('deployment', {}).get('etcd', {}).get('host', [])
    hosts = set()
    for index in range(replicas):
        for text in texts:
            for variable, value in {'POD_NAME': f'{name}-{index}', 'MY_POD_NAME': f'{name}-{index}',
                                    'POD_NAMESPACE': ns, 'MY_POD_NAMESPACE': ns}.items():
                text = text.replace('$(' + variable + ')', value)
            hosts.update(host.strip('[]') for host in re.findall(r'https?://(\[[^\]]+\]|[^/:,\s]+)', text))
    if any('$' in host or '[' in host for host in hosts):
        raise ValueError('unresolved endpoint placeholders; render the final manifest first')
    domains = {host.split('.svc.', 1)[1] for host in hosts if '.svc.' in host}
    if len(domains) != 1:
        raise ValueError('cannot infer a unique Kubernetes cluster DNS domain from etcd endpoints')
    domain = domains.pop()
    labels = sts['spec']['template']['metadata']['labels']
    services = [d['metadata']['name'] for d in docs if d['kind'] == 'Service' and
                d['metadata'].get('namespace') == ns and d['spec'].get('selector') and
                all(labels.get(k) == v for k, v in d['spec']['selector'].items())]
    if headless not in services:
        raise ValueError('etcd headless Service missing from rendered manifest')
    for service in services:
        hosts.update((service, f'{service}.{ns}', f'{service}.{ns}.svc', f'{service}.{ns}.svc.{domain}'))
    for index in range(replicas):
        member = f'{name}-{index}.{headless}'
        hosts.update((member, f'{member}.{ns}', f'{member}.{ns}.svc', f'{member}.{ns}.svc.{domain}'))
    dns, ips = {'localhost'}, {'127.0.0.1'}
    hosts.discard('0.0.0.0')
    hosts.discard('::')
    for host in hosts:
        try:
            ips.add(str(ipaddress.ip_address(host)))
        except ValueError:
            if not re.fullmatch(r'[A-Za-z0-9.-]+', host):
                raise ValueError('invalid DNS name in rendered endpoint')
            dns.add(host)
    return dict(environment=environment, context=context, namespace=ns, statefulset=name,
                replicas=replicas, security=sec, dns=sorted(dns), ips=sorted(ips),
                trust_sha256=hashlib.sha256(trust).hexdigest())


def private_path(path, directory=False):
    if path.is_symlink() or (os.name == 'nt' and path.stat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError('state paths must not be symlinks or junctions')
    if os.name == 'nt':
        result = subprocess.run(['whoami', '/user', '/fo', 'csv', '/nh'], capture_output=True, text=True, check=True)
        sid = next(csv.reader(result.stdout.strip().splitlines()))[1]
        if not re.fullmatch(r'S-1-[0-9-]+', sid):
            raise ValueError('cannot identify the current Windows security principal')
        # Only dedicated, script-owned paths are passed here, never a parent directory.
        for args in (['/reset'], ['/inheritance:r', '/grant:r', f'*{sid}:' + ('(OI)(CI)F' if directory else 'F')]):
            result = subprocess.run(['icacls', str(path)] + args, capture_output=True)
            if result.returncode:
                raise ValueError('unable to restrict Windows ACL on the state path')
    else:
        if path.stat().st_uid != os.getuid():
            raise ValueError('state path must be owned by the current operator')
        path.chmod(0o700 if directory else 0o600)


def save(path, data):
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            private_path(tmp)
            json.dump(data, stream, ensure_ascii=False, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            tmp.unlink(missing_ok=True)
            raise
    try:
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def generate(ident, trust, days=365):
    now = dt.datetime.now(dt.timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, ident['environment'] + ' MagicBox etcd CA')])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - dt.timedelta(minutes=5)).not_valid_after(now + dt.timedelta(days=3650))
          .add_extension(x509.BasicConstraints(ca=True, path_length=0), True)
          .add_extension(x509.KeyUsage(True, False, False, False, False, True, True, False, False), True)
          .sign(ca_key, hashes.SHA256()))
    pem_key = lambda key: key.private_bytes(PEM, serialization.PrivateFormat.PKCS8,
                                             serialization.NoEncryption()).decode()
    material = {'format': 1, 'identity': ident, 'cluster_uid': None, 'ca.crt': ca.public_bytes(PEM).decode(),
                'ca.key': pem_key(ca_key), 'root-password': secrets.token_urlsafe(36),
                'apisix-password': secrets.token_urlsafe(36)}
    material['apisix-ca-bundle.crt'] = (trust + ca.public_bytes(PEM)).decode()
    san = x509.SubjectAlternativeName([x509.DNSName(n) for n in ident['dns']] +
                                     [x509.IPAddress(ipaddress.ip_address(n)) for n in ident['ips']])
    for role in ('server', 'peer'):
        key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
        usage = [ExtendedKeyUsageOID.SERVER_AUTH]
        if role == 'peer':
            usage.append(ExtendedKeyUsageOID.CLIENT_AUTH)
        cert = (x509.CertificateBuilder().subject_name(x509.Name([
            x509.NameAttribute(NameOID.COMMON_NAME, ident['environment'] + ' etcd ' + role)]))
            .issuer_name(ca_name).public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - dt.timedelta(minutes=5)).not_valid_after(now + dt.timedelta(days=days))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), True)
            .add_extension(x509.KeyUsage(True, False, True, False, False, False, False, False, False), True)
            .add_extension(san, False).add_extension(x509.ExtendedKeyUsage(usage), False)
            .sign(ca_key, hashes.SHA256()))
        material[role + '.crt'] = cert.public_bytes(PEM).decode()
        material[role + '.key'] = pem_key(key)
    return material


def validate(material, ident, trust, min_days=30, allow_expired_leaves=False):
    if material.get('format') != 1:
        raise ValueError('unsupported local material format')
    if material.get('identity') != ident:
        raise ValueError('environment/context/names/replicas/trust bundle changed; use a reviewed migration, not regeneration')
    now = dt.datetime.now(dt.timezone.utc)
    ca = x509.load_pem_x509_certificate(material['ca.crt'].encode())
    ca.verify_directly_issued_by(ca)
    if not ca.extensions.get_extension_for_class(x509.BasicConstraints).value.ca:
        raise ValueError('invalid CA certificate')
    for role in ('ca', 'server', 'peer'):
        cert = x509.load_pem_x509_certificate(material[role + '.crt'].encode())
        key = serialization.load_pem_private_key(material[role + '.key'].encode(), password=None)
        public = lambda k: k.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        if public(key.public_key()) != public(cert.public_key()):
            raise ValueError('certificate/private key mismatch: ' + role)
        if cert.not_valid_before_utc > now or (cert.not_valid_after_utc <= now + dt.timedelta(days=min_days) and
                not (allow_expired_leaves and role != 'ca')):
            raise ValueError('certificate expired or nearing expiry; explicit renewal required: ' + role)
        if role != 'ca':
            cert.verify_directly_issued_by(ca)
            if cert.extensions.get_extension_for_class(x509.BasicConstraints).value.ca:
                raise ValueError('leaf certificate must not be a CA')
            san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
            if set(san.get_values_for_type(x509.DNSName)) != set(ident['dns']) or \
               {str(ip) for ip in san.get_values_for_type(x509.IPAddress)} != set(ident['ips']):
                raise ValueError('certificate SAN does not match rendered environment')
            expected = {ExtendedKeyUsageOID.SERVER_AUTH}
            if role == 'peer':
                expected.add(ExtendedKeyUsageOID.CLIENT_AUTH)
            if set(cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value) != expected:
                raise ValueError('incorrect certificate extended key usage')
    if material['apisix-ca-bundle.crt'].encode() != trust + material['ca.crt'].encode():
        raise ValueError('APISIX trust bundle does not preserve the supplied original trust chain')
    if material['root-password'] == material['apisix-password'] or any(
            not re.fullmatch(r'[A-Za-z0-9_-]{40,}', material[k]) for k in ('root-password', 'apisix-password')):
        raise ValueError('invalid or reused account passwords')


def secret_objects(material):
    ident = material['identity']
    sec = ident['security']
    definitions = [('ca_secret', 'Opaque', {'ca.crt': material['ca.crt'],
                     'apisix-ca-bundle.crt': material['apisix-ca-bundle.crt']}),
                   ('server_tls_secret', 'kubernetes.io/tls', {'tls.crt': material['server.crt'], 'tls.key': material['server.key']}),
                   ('peer_tls_secret', 'kubernetes.io/tls', {'tls.crt': material['peer.crt'], 'tls.key': material['peer.key']}),
                   ('root_secret', 'Opaque', {'password': material['root-password']}),
                   ('apisix_secret', 'Opaque', {'password': material['apisix-password']})]
    return [{'apiVersion': 'v1', 'kind': 'Secret', 'type': kind,
             'metadata': {'name': sec[name], 'namespace': ident['namespace'],
                          'annotations': {'gateway.mbox.local/environment': ident['environment']}},
             'data': {k: base64.b64encode(v.encode()).decode() for k, v in data.items()}}
            for name, kind, data in definitions]


def kubectl(context, args, body=None):
    result = subprocess.run(['kubectl', '--context', context] + args,
                            input=json.dumps(body) if body else None,
                            capture_output=True, text=True, encoding='utf-8')
    if result.returncode:
        # kubectl diagnostics may contain submitted Secret values; do not echo them.
        raise RuntimeError('kubectl failed; check context/RBAC/connectivity or a concurrent Secret creation, then rerun')
    return json.loads(result.stdout) if result.stdout.strip() else None


def upload(material, path, call=kubectl):
    ident = material['identity']
    context, ns = ident['context'], ident['namespace']
    uid = call(context, ['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid']
    if not uid or material.get('cluster_uid') not in (None, uid):
        raise ValueError('context now points to a different cluster; refusing credential reuse')
    namespace = call(context, ['get', 'namespace', ns, '--ignore-not-found', '-o', 'json'])
    missing = []
    # Check ALL existing Secrets before creating any; never update/patch/replace.
    for obj in secret_objects(material):
        old = call(context, ['-n', ns, 'get', 'secret', obj['metadata']['name'], '--ignore-not-found', '-o', 'json']) if namespace else None
        if old:
            if old.get('type', 'Opaque') != obj['type'] or old.get('data', {}) != obj['data']:
                raise ValueError('existing Secret differs; refusing overwrite: ' + obj['metadata']['name'])
        else:
            missing.append(obj)
    if material.get('cluster_uid') is None:
        material['cluster_uid'] = uid
        save(path, material)  # persist binding before any cluster mutation
    if not namespace:
        call(context, ['create', '-f', '-', '-o', 'json'],
             {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {'name': ns}})
    for obj in missing:
        created = call(context, ['create', '-f', '-', '-o', 'json'], obj)
        if created.get('data') != obj['data'] or created.get('type') != obj['type']:
            raise RuntimeError('created Secret changed by admission; stop and inspect the cluster')
    return len(missing)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True, help='rendered deploy/Helm manifest with security config')
    parser.add_argument('--environment', required=True)
    parser.add_argument('--context', required=True)
    parser.add_argument('--state-dir', required=True, help='fixed deploy/config/security directory or legacy external private directory')
    parser.add_argument('--trust-bundle', required=True, help='original APISIX public/internal CA bundle (public certs only)')
    parser.add_argument('--valid-days', type=int, default=365)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--auto', action='store_true', help='detect new/HTTP/secure deployment and initialize or migrate')
    group.add_argument('--reset-ca', action='store_true', help='reset CA and certificates, preserving cluster data and passwords')
    group.add_argument('--apply', action='store_true', help='create/verify five Secrets in the explicit context')
    group.add_argument('--refresh-gateway-image', action='store_true', help='verify and pin the selected APISIX image')
    group.add_argument('--renew', action='store_true', help='renew leaf certificates and update the bound cluster')
    group.add_argument('--check', action='store_true', help='only verify existing local material; never generate')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]{0,47}', args.environment):
        raise ValueError('environment must be a short lowercase name')
    if not 31 <= args.valid_days <= 825:
        raise ValueError('valid-days must be between 31 and 825')
    manifest = Path(args.manifest).read_text(encoding='utf-8')
    requested = Path(args.state_dir).absolute()
    if requested.is_symlink() or (requested.exists() and os.name == 'nt' and
                                 requested.stat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError('state directory must not be a symlink')
    directory = requested.resolve()
    fixed = REPO / 'deploy/config/security'
    for ancestor in (requested, *requested.parents):
        if ancestor.is_symlink() or (ancestor.exists() and os.name == 'nt' and
                                    ancestor.stat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            raise ValueError('state directory ancestors must not be symlinks/junctions')
    if directory == REPO or directory == Path(directory.anchor):
        raise ValueError('credentials directory must be dedicated, not a repository or filesystem root')
    if directory != fixed and REPO in directory.parents:
        ignored = subprocess.run(['git', '-C', str(REPO), 'check-ignore', '--quiet',
                                  str(directory / 'material.json')], capture_output=True)
        if ignored.returncode != 0:
            raise ValueError('custom credentials directory inside repository must be Git-ignored, or use a path outside the repository')
    path = directory / 'material.json'
    if directory.exists() and any(p.name not in ('material.json', '.prepare.lock', 'renewal.json', 'renewal-backup.json',
            'apisix-trusted-ca.crt', 'trust-context.json', 'reset.json', 'reset-backup.json',
            'upgrade.json', 'upgrade-backup.json', 'etcd-before-upgrade.db') for p in directory.iterdir()):
        raise ValueError('use a dedicated state directory without unrelated files')
    if (args.check or args.renew or args.refresh_gateway_image) and not path.exists():
        raise ValueError('no existing environment materials to check')
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_path(directory, directory=True)
    lock = directory / '.prepare.lock'
    # Exclusion covers local generation AND cluster create operations.
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise ValueError('preparation is locked; after a crash, confirm no preparer is running before removing .prepare.lock') from None
    os.close(fd)
    try:
        from trust_store import ensure_trust
        if (directory / 'upgrade.json').exists() and not args.auto:
            raise ValueError('security upgrade pending; rerun init-security.sh')
        if (directory / 'reset.json').exists() and not args.reset_ca:
            raise ValueError('CA reset pending; rerun security/reset-ca.sh')
        detected = None
        if args.auto:
            from detect_security import detect
            detected = detect(manifest, args.context, directory)
            if detected == 'new':
                from new_environment import check_storage
                check_storage(manifest, args.context)
            print({'new': '检测结果：新环境，准备 HTTPS 部署材料。', 'upgrade': '检测结果：旧环境或未完成升级，自动迁移；业务将暂时中断。', 'secure': '检测结果：已升级环境，只核验，不重新部署。'}[detected], flush=True)
        trust = ensure_trust(Path(args.trust_bundle), directory, manifest, args.context, args.environment,
                             online=args.apply or args.renew or args.reset_ca or args.auto, new=detected == 'new')
        ident = identity(manifest, args.environment, args.context, trust)
        if args.reset_ca:
            from reset_etcd_ca import reset_ca
            reset_ca(ident, trust, path, manifest, args.valid_days)
            return
        if path.exists():
            private_path(path)
            material = json.loads(path.read_text(encoding='utf-8'))
        else:
            if args.apply or args.auto:
                for key in ('ca_secret', 'server_tls_secret', 'peer_tls_secret', 'root_secret', 'apisix_secret'):
                    found = kubectl(args.context, ['-n', ident['namespace'], 'get', 'secret',
                                    ident['security'][key], '--ignore-not-found', '-o', 'json'])
                    if found:
                        raise ValueError('cluster security already exists but local materials are missing; restore them or use reset-ca.sh')
            material = generate(ident, trust, args.valid_days)
            validate(material, ident, trust)
            save(path, material)
        if args.refresh_gateway_image:
            if (directory / 'renewal.json').exists():
                raise ValueError('certificate renewal is pending; finish it before refreshing the image')
            validate(material, ident, trust)
            from trust_store import refresh_gateway_image
            image = refresh_gateway_image(manifest, material, trust, directory)
            print('网关镜像信任已核验，已记录摘要：' + image)
            print('下一步：使用同一份配置执行原部署入口。')
            return
        if args.renew:
            from renew_etcd_security import renew
            renew(material, ident, trust, path, args.valid_days)
            return
        if (directory / 'renewal.json').exists():
            raise ValueError('renewal is pending; rerun security/renew-certs.sh before prepare/check')
        validate(material, ident, trust)
        if detected == 'secure':
            from detect_security import verify_secrets
            verify_secrets(material)
        created = upload(material, path) if (args.apply or detected in ('new', 'upgrade')) else None
        if detected in ('upgrade', 'secure'):
            from upgrade_etcd_security import upgrade
            upgrade(material, ident, trust, path, manifest)
            return
        if detected == 'new':
            print('新环境 HTTPS 材料已就绪。下一步执行部署脚本，首次部署直接使用 HTTPS 和认证。', flush=True)
            return
        cert = x509.load_pem_x509_certificate(material['server.crt'].encode())
        print(f"Environment {args.environment}: certificates/passwords verified; expiry {cert.not_valid_after_utc.date()}")
        print(f"Private state: {path} (contains CA private key and passwords; do not publish)")
        print(f"Created {created} Secrets; existing matching Secrets preserved" if args.apply else
              'Local preparation only; no cluster changes. Use --apply to create/verify Secrets.')
    finally:
        lock.unlink()


if __name__ == '__main__':
    try:
        main()
    except (ValueError, RuntimeError, OSError, KeyError, StopIteration) as exc:
        raise SystemExit(str(exc)) from None
