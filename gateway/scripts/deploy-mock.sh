#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="mboxgateway-test"

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
kubectl --namespace "${NAMESPACE}" create configmap mock-dispatcher-source \
  --from-file=server.py="${PROJECT_DIR}/tests/mock-dispatcher/server.py" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "${PROJECT_DIR}/tests/k8s/mock-dispatcher.yaml"
kubectl --namespace "${NAMESPACE}" rollout restart deployment/mock-dispatcher
kubectl --namespace "${NAMESPACE}" rollout status deployment/mock-dispatcher --timeout=120s
kubectl --namespace "${NAMESPACE}" rollout status deployment/mboxgw-ha-probe --timeout=120s
kubectl --namespace "${NAMESPACE}" rollout status deployment/mboxgw-loadgen --timeout=120s
