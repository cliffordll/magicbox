#!/usr/bin/env python3
"""Reject secrets and missing security references in production Helm output."""

from __future__ import annotations

import sys


manifest = sys.stdin.read()
for forbidden in (
    "dev-only",
    "BEGIN PRIVATE KEY",
    "gateway-log-auth-sentinel",
    "gateway-log-cookie-sentinel",
):
    assert forbidden not in manifest, f"forbidden production content: {forbidden}"

for required in (
    "replicas: 2",
    "type: RollingUpdate",
    "maxUnavailable: 0",
    "maxSurge: 1",
    "kind: PodDisruptionBudget",
    "minAvailable: 1",
    "requiredDuringSchedulingIgnoredDuringExecution:",
    "topologyKey: kubernetes.io/hostname",
    "topologyKey: topology.kubernetes.io/zone",
    "whenUnsatisfiable: DoNotSchedule",
    'worker_shutdown_timeout: "240s"',
    "terminationGracePeriodSeconds: 300",
    "kind: NetworkPolicy",
    "name: mboxgw-gateway-boundary",
    "ipBlock:",
    'cidr: "192.0.2.10/32"',
    "name: mboxgw-dispatcher-credentials",
    "secretName: mboxgw-public-tls",
    'secretName: "mboxgw-etcd-ca"',
    "name: mboxgw-etcd-credentials",
):
    assert required in manifest, f"missing production security reference: {required}"

assert "kind: Secret\nmetadata:\n  name: mboxgw-dispatcher-credentials" not in manifest
assert "kind: Secret\nmetadata:\n  name: mboxgw-admin-credentials" not in manifest
print("production manifest: secret references and security boundaries passed")
