"""StatefulSet convergence checks that also support OnDelete updates."""
import argparse
import json
import subprocess
import time


def kubectl(context, args):
    result = subprocess.run(['kubectl', '--context', context] + args,
                            capture_output=True, text=True, encoding='utf-8')
    if result.returncode:
        raise RuntimeError('cannot read etcd workloads; check Kubernetes context and permissions')
    return json.loads(result.stdout)


def check_members(sts, pods, require_ready=True):
    status, meta = sts.get('status', {}), sts['metadata']
    revision = status.get('updateRevision')
    if not revision or status.get('observedGeneration', 0) < meta.get('generation', 1):
        raise ValueError('etcd controller has not observed the target template')
    start = sts['spec'].get('ordinals', {}).get('start', 0)
    names = {f"{meta['name']}-{i}" for i in range(start, start + sts['spec'].get('replicas', 1))}
    if any(not p for p in pods) or {p['metadata']['name'] for p in pods} != names or len(pods) != len(names):
        raise ValueError('etcd Pod count or identities do not match the StatefulSet')
    for pod in pods:
        pm = pod['metadata']
        if pm.get('deletionTimestamp') or not any(
                o.get('uid') == meta['uid'] and o.get('controller')
                for o in pm.get('ownerReferences', [])):
            raise ValueError('etcd Pod is terminating or has a different owner')
        if pm.get('labels', {}).get('controller-revision-hash') != revision:
            raise ValueError('etcd Pod has a pending deployment; complete the controlled member update first')
        if require_ready and not any(c.get('type') == 'Ready' and c.get('status') == 'True'
                                     for c in pod.get('status', {}).get('conditions', [])):
            raise ValueError('etcd Pod is not Ready')


def wait_members(context, namespace, name, timeout=300, call=kubectl):
    deadline = time.monotonic() + timeout
    while True:
        sts = call(context, ['-n', namespace, 'get', 'statefulset', name, '-o', 'json'])
        selector = ','.join(k + '=' + v for k, v in sts['spec']['selector']['matchLabels'].items())
        pods = call(context, ['-n', namespace, 'get', 'pods', '-l', selector, '-o', 'json'])['items']
        try:
            check_members(sts, pods)
            return
        except ValueError as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(str(exc)) from None
        time.sleep(2)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--context', required=True)
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--name', required=True)
    parser.add_argument('--timeout', default='300s')
    args = parser.parse_args()
    value = args.timeout
    seconds = float(value[:-1]) * {'s': 1, 'm': 60, 'h': 3600}[value[-1]] if value[-1].isalpha() else float(value)
    wait_members(args.context, args.namespace, args.name, seconds)
