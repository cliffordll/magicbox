"""Compare workload specs without treating API defaulting as operator drift."""
import copy


def normalized(spec):
    spec = copy.deepcopy(spec)
    pod = spec.get('template', {}).get('spec', {})
    for volume in pod.get('volumes', []):
        for kind in ('secret', 'configMap', 'downwardAPI', 'projected'):
            if kind in volume:
                volume[kind].setdefault('defaultMode', 420)
    for container in (pod.get('containers') or []) + (pod.get('initContainers') or []):
        for name in ('readinessProbe', 'livenessProbe', 'startupProbe'):
            if name not in container:
                continue
            probe = container[name]
            for key, value in {'timeoutSeconds': 1, 'periodSeconds': 10,
                               'successThreshold': 1, 'failureThreshold': 3}.items():
                probe.setdefault(key, value)
            if 'httpGet' in probe:
                probe['httpGet'].setdefault('scheme', 'HTTP')
    return spec


def same_spec(left, right, scaling=False):
    a, b = normalized(left['spec']), normalized(right['spec'])
    if scaling:
        a.pop('replicas', None)
        b.pop('replicas', None)
    return a == b
