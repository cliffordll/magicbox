#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${NAMESPACE:-mboxgateway-system}"
export DISPATCHER_UPSTREAM=mock-dispatcher.mboxgateway-test.svc.cluster.local:80
APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY:-dev-only-mboxgw-admin-key}"
DEV_TRAFFIC_POLICY="${PROJECT_DIR}/config/traffic-policy-dev.json"
PIDS=()
RESTORE_ROUTE=false

cleanup() {
  if [[ "${RESTORE_ROUTE}" == true ]]; then
    APISIX_ADMIN_URL=http://127.0.0.1:19180 \
      APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
      TRAFFIC_POLICY_FILE="${DEV_TRAFFIC_POLICY}" \
      bash scripts/sync-routes.sh >/dev/null 2>&1 || true
  fi
  for pid in "${PIDS[@]:-}"; do
    kill "${pid}" 2>/dev/null || true
  done
}
trap cleanup EXIT

cd "${PROJECT_DIR}"
make install-dev
bash scripts/deploy-mock.sh

kubectl --namespace "${NAMESPACE}" port-forward service/mboxgw-gateway 19080:80 >/tmp/mboxgw-gateway-port-forward.log 2>&1 &
PIDS+=("$!")
kubectl --namespace "${NAMESPACE}" port-forward service/mboxgw-admin 19180:9180 >/tmp/mboxgw-admin-port-forward.log 2>&1 &
PIDS+=("$!")
kubectl --namespace mboxgateway-test port-forward service/mock-dispatcher 18080:80 >/tmp/mboxdisp-port-forward.log 2>&1 &
PIDS+=("$!")
kubectl --namespace "${NAMESPACE}" port-forward service/mboxgw-prometheus-metrics 19291:9091 >/tmp/mboxgw-metrics-port-forward.log 2>&1 &
PIDS+=("$!")

for url in http://127.0.0.1:19080/ http://127.0.0.1:19180/apisix/admin/routes http://127.0.0.1:18080/healthz http://127.0.0.1:19291/apisix/prometheus/metrics; do
  ready=false
  for _ in {1..40}; do
    if curl --silent --output /dev/null "${url}"; then
      ready=true
      break
    fi
    sleep 0.25
  done
  if [[ "${ready}" != true ]]; then
    echo "port-forward did not become ready: ${url}" >&2
    exit 1
  fi
done

TEST_STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
TEST_RUN_ID="$(date -u +%s%N)"

APISIX_ADMIN_URL=http://127.0.0.1:19180 \
  APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
  TRAFFIC_POLICY_FILE="${DEV_TRAFFIC_POLICY}" \
  bash scripts/sync-routes.sh
RESTORE_ROUTE=true

GATEWAY_URL=http://127.0.0.1:19080 \
  MOCK_URL=http://127.0.0.1:18080 \
  python3 tests/e2e_gateway.py

for traffic_case in \
  rate-source rate-agent rate-gateway \
  connection-source connection-agent connection-gateway; do
  APISIX_ADMIN_URL=http://127.0.0.1:19180 \
    APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
    TRAFFIC_POLICY_FILE="${PROJECT_DIR}/tests/traffic-policy-strict.json" \
    TRAFFIC_COUNTER_GROUP="gateway-e2e-${TEST_RUN_ID}-${traffic_case}" \
    bash scripts/sync-routes.sh >/dev/null
  GATEWAY_URL=http://127.0.0.1:19080 \
    python3 tests/e2e_traffic.py "${traffic_case}"
done

GATEWAY_URL=http://127.0.0.1:19080 \
  METRICS_URL=http://127.0.0.1:19291/apisix/prometheus/metrics \
  python3 tests/e2e_observability.py

gateway_logs=""
gateway_pod="$(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --field-selector status.phase=Running \
    --sort-by=.metadata.creationTimestamp \
    --output name | tail -n 1
)"
if [[ -z "${gateway_pod}" ]]; then
  echo "No running Gateway pod found" >&2
  exit 1
fi
for _ in {1..30}; do
  gateway_logs="$(kubectl --namespace "${NAMESPACE}" logs "${gateway_pod}" -c apisix --since-time="${TEST_STARTED_AT}")"
  if printf '%s\n' "${gateway_logs}" | grep --fixed-strings --quiet -- gateway-e2e-request-01; then
    break
  fi
  sleep 0.5
done
dispatcher_logs="$(kubectl --namespace mboxgateway-test logs --selector app=mock-dispatcher --all-containers --prefix=true --since-time="${TEST_STARTED_AT}")"
combined_logs="${gateway_logs}"$'\n'"${dispatcher_logs}"
for sensitive_value in \
  gateway-log-auth-sentinel-7f43 \
  gateway-log-cookie-sentinel-7f43 \
  gateway-log-body-sentinel-7f43 \
  gateway-log-query-sentinel-7f43 \
  gateway-log-internal-sentinel-7f43 \
  gateway-log-route-sentinel-7f43 \
  gateway-log-runtime-sentinel-7f43 \
  dev-only-mboxgw-admin-key \
  dev-only-mboxgw-dispatcher-token; do
  if printf '%s\n' "${combined_logs}" | grep --fixed-strings --quiet -- "${sensitive_value}"; then
    echo "sensitive value found in runtime logs" >&2
    exit 1
  fi
done
printf '%s\n' "${gateway_logs}" | python3 tests/validate_logs.py
