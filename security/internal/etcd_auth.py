#!/usr/bin/env python3
"""Initialize/verify etcd RBAC over verified HTTPS; never reset an existing password."""
import argparse
import base64
import json
from pathlib import Path
import ssl
import urllib.error
import urllib.request


class AuthError(RuntimeError):
    pass


class Client:
    def __init__(self, endpoint, ca, token=''):
        if not endpoint.startswith('https://'):
            raise ValueError('etcd administration requires HTTPS')
        self.endpoint = endpoint.rstrip('/')
        self.context = ssl.create_default_context(cafile=str(ca))
        self.token = token

    def call(self, path, body=None):
        headers = {'Content-Type': 'application/json'}
        if self.token:
            headers['Authorization'] = self.token
        request = urllib.request.Request(self.endpoint + '/v3/' + path,
                                         json.dumps(body or {}).encode(), headers)
        try:
            with urllib.request.urlopen(request, context=self.context, timeout=15) as response:
                result = json.load(response)
        except urllib.error.HTTPError as exc:
            # Do not print request bodies, credentials or bearer tokens.
            raise AuthError(f'etcd {path} rejected (HTTP {exc.code})') from None
        if 'error' in result:
            raise AuthError(f'etcd {path} rejected')
        return result

    def login(self, user, password):
        self.token = self.call('auth/authenticate', {'name': user, 'password': password})['token']


def b64(value):
    return base64.b64encode(value.encode()).decode()


def permissions(prefix):
    # Grant the exact root plus children, NOT /apisix-other.
    child = prefix.rstrip('/') + '/'
    return [dict(permType='READWRITE', key=b64(prefix)),
            dict(permType='READWRITE', key=b64(child),
                 range_end=b64(child[:-1] + '0'))]


def verify(client, user, prefix):
    if set(client.call('auth/user/get', {'name': 'root'}).get('roles', [])) != {'root'}:
        raise AuthError('root must have exactly the root role')
    if set(client.call('auth/user/get', {'name': user}).get('roles', [])) != {user}:
        raise AuthError('APISIX user has unexpected roles; manual review required')
    actual = client.call('auth/role/get', {'role': user}).get('perm', [])
    normalize = lambda p: (p.get('key', ''), p.get('range_end', ''),
                           str(p.get('permType', 'READ')).replace('READWRITE', '2'))
    if sorted(map(normalize, actual)) != sorted(map(normalize, permissions(prefix))):
        raise AuthError('APISIX role differs from the expected exact root/child permissions')


def bootstrap(endpoint, ca, root_password, app_password, user='mbox-apisix', prefix='/apisix'):
    if not root_password or not app_password or root_password == app_password:
        raise ValueError('distinct nonempty root/APISIX passwords required')
    if user == 'root' or not user or not prefix.startswith('/') or prefix == '/' or prefix.endswith('/'):
        raise ValueError('non-root user and a nonempty slash-prefixed root without trailing slash required')
    client = Client(endpoint, ca)
    try:
        enabled = client.call('auth/status').get('enabled', False)
    except AuthError:
        client.login('root', root_password)
        enabled = client.call('auth/status').get('enabled', False)
    if enabled:
        client.login('root', root_password)
    users = client.call('auth/user/list').get('users', [])
    if not enabled and users:
        # A partial bootstrap cannot verify an existing password while auth is disabled.
        # Fail closed instead of silently resetting it or enabling unknown credentials.
        raise AuthError('auth is disabled but users already exist; recover the partial bootstrap manually')
    if not enabled:
        client.call('auth/user/add', {'name': 'root', 'password': root_password})
        client.call('auth/user/grant', {'user': 'root', 'role': 'root'})
    if user not in users:
        roles = client.call('auth/role/list').get('roles', [])
        if user in roles:
            raise AuthError('APISIX role already exists without its user; manual review required')
        client.call('auth/role/add', {'name': user})
        for permission in permissions(prefix):
            client.call('auth/role/grant', {'name': user, 'perm': permission})
        client.call('auth/user/add', {'name': user, 'password': app_password})
        client.call('auth/user/grant', {'user': user, 'role': user})
    verify(client, user, prefix)
    if not enabled:
        client.call('auth/enable')
        client.login('root', root_password)
    client.call('maintenance/status')
    members = client.call('cluster/member/list').get('members', [])
    if not members or any(not url.startswith('https://') for member in members
                          for url in member.get('peerURLs', []) + member.get('clientURLs', [])):
        raise AuthError('all member peer/client URLs must be HTTPS before completing bootstrap')
    app = Client(endpoint, ca)
    app.login(user, app_password)
    app.call('kv/range', {'key': b64(prefix), 'limit': '1'})
    for caller in (Client(endpoint, ca), app):
        key = prefix if not caller.token else '/mbox-auth-boundary-check'
        try:
            caller.call('kv/range', {'key': b64(key), 'limit': '1'})
        except AuthError:
            continue
        raise AuthError('anonymous or out-of-prefix access unexpectedly succeeded')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoint', required=True)
    parser.add_argument('--ca', required=True)
    parser.add_argument('--root-password-file', required=True)
    parser.add_argument('--apisix-password-file', required=True)
    parser.add_argument('--user', default='mbox-apisix')
    parser.add_argument('--prefix', default='/apisix')
    args = parser.parse_args()
    bootstrap(args.endpoint, args.ca,
              Path(args.root_password_file).read_text(encoding='utf-8').rstrip('\r\n'),
              Path(args.apisix_password_file).read_text(encoding='utf-8').rstrip('\r\n'),
              args.user, args.prefix)
    print('etcd authentication and APISIX permission boundary verified')


if __name__ == '__main__':
    try:
        main()
    except (AuthError, ValueError, OSError, urllib.error.URLError) as exc:
        raise SystemExit(str(exc)) from None
