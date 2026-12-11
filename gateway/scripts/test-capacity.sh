#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${NAMESPACE:-mboxgateway-system}"
APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY:-dev-only-mboxgw-admin-key}"
CAPACITY_REQUESTS="${CAPACITY_REQUESTS:-200}"
CAPACITY_REQUEST_CONCURRENCY="${CAPACITY_REQUEST_CONCURRENCY:-20}"
CAPACITY_REQUEST_DURATION_SECONDS="${CAPACITY_REQUEST_DURATION_SECONDS:-0}"
CAPACITY_REQUEST_RATE="${CAPACITY_REQUEST_RATE:-0}"
CAPACITY_SSE_CONCURRENCY="${CAPACITY_SSE_CONCURRENCY:-30}"
CAPACITY_SSE_CHUNKS="${CAPACITY_SSE_CHUNKS:-5}"
CAPACITY_SSE_DELAY_MS="${CAPACITY_SSE_DELAY_MS:-200}"
CAPACITY_RUN_ID="${CAPACITY_RUN_ID:-gateway-$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM}"
CAPACITY_RESOURCE_PROFILE="${CAPACITY_RESOURCE_PROFILE:-unspecified}"
CAPACITY_AGENT_ID="${CAPACITY_AGENT_ID:-capacity-runtime}"
CAPACITY_RUNTIME_COUNT="${CAPACITY_RUNTIME_COUNT:-1}"
CAPACITY_IDLE_SECONDS="${CAPACITY_IDLE_SECONDS:-1}"
CAPACITY_TARGET_CONCURRENCY_PER_RUNTIME="${CAPACITY_TARGET_CONCURRENCY_PER_RUNTIME:-0}"
CAPACITY_ROUTE_IDS_JSON="${CAPACITY_ROUTE_IDS_JSON:-}"
CAPACITY_USE_EXISTING_PLATFORM="${CAPACITY_USE_EXISTING_PLATFORM:-false}"
CAPACITY_LOADGEN_RESOURCE="${CAPACITY_LOADGEN_RESOURCE:-deployment/mboxgw-loadgen}"
ADMIN_FORWARD_PID=""
RESTORE_ROUTE=false
MOCK_DEPLOYED=false
LOADGEN_NAMESPACE=mboxgateway-test
LOAD_RESULT="$(mktemp)"

cleanup() {
  if [[ "${RESTORE_ROUTE}" == true ]]; then
    APISIX_ADMIN_URL=http://127.0.0.1:19180 \
      APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
      TRAFFIC_POLICY_FILE="${PROJECT_DIR}/config/traffic-policy-dev.json" \
      bash scripts/sync-routes.sh >/dev/null 2>&1 || true
  fi
  if [[ -n "${ADMIN_FORWARD_PID}" ]]; then
    kill "${ADMIN_FORWARD_PID}" 2>/dev/null || true
  fi
  if [[ "${MOCK_DEPLOYED}" == true ]]; then
    kubectl --namespace mboxgateway-test scale deployment mock-dispatcher \
      --replicas=1 >/dev/null 2>&1 || true
  fi
  rm -f "${LOAD_RESULT}"
}
trap cleanup EXIT

cd "${PROJECT_DIR}"
make install-dev
if [[ "${CAPACITY_USE_EXISTING_PLATFORM}" == true ]]; then
  LOADGEN_NAMESPACE=mboxplatform-system
  [[ -n "${CAPACITY_ROUTE_IDS_JSON}" ]]
  kubectl --namespace "${LOADGEN_NAMESPACE}" get "${CAPACITY_LOADGEN_RESOURCE}" >/dev/null
else
  export DISPATCHER_UPSTREAM=mock-dispatcher.mboxgateway-test.svc.cluster.local:80
  bash scripts/deploy-mock.sh
  MOCK_DEPLOYED=true
  kubectl --namespace mboxgateway-test scale deployment mock-dispatcher --replicas=2
  kubectl --namespace mboxgateway-test rollout status deployment/mock-dispatcher --timeout=2m
fi
kubectl --namespace "${NAMESPACE}" port-forward service/mboxgw-admin 19180:9180 >/tmp/mboxgw-capacity-admin-port-forward.log 2>&1 &
ADMIN_FORWARD_PID="$!"
ready=false
for _ in {1..40}; do
  if curl --silent --output /dev/null http://127.0.0.1:19180/apisix/admin/routes; then
    ready=true
    break
  fi
  sleep 0.25
done
[[ "${ready}" == true ]]

APISIX_ADMIN_URL=http://127.0.0.1:19180 \
  APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
  TRAFFIC_POLICY_FILE="${PROJECT_DIR}/tests/traffic-policy-capacity.json" \
  TRAFFIC_COUNTER_GROUP="capacity-$(date -u +%s%N)" \
  bash scripts/sync-routes.sh >/dev/null
RESTORE_ROUTE=true

gateway_pod="$(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --field-selector status.phase=Running \
    --output jsonpath='{.items[0].metadata.name}'
)"
sample_cgroup() {
  kubectl --namespace "${NAMESPACE}" exec "${gateway_pod}" -c apisix -- sh -c \
    'if [ -f /sys/fs/cgroup/memory.current ]; then memory=$(cat /sys/fs/cgroup/memory.current); peak=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo "$memory"); cpu=$(sed -n "s/^usage_usec //p" /sys/fs/cgroup/cpu.stat); pids=$(cat /sys/fs/cgroup/pids.current); else memory=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes); peak=$(cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes); cpu_ns=$(cat /sys/fs/cgroup/cpu,cpuacct/cpuacct.usage); cpu=$((cpu_ns / 1000)); pids=$(cat /sys/fs/cgroup/pids/pids.current); fi; fds=$(find /proc/1/fd -maxdepth 1 -type l | wc -l); echo "$memory $peak $cpu $pids $fds"'
}

read -r memory_before memory_peak_before cpu_before _ _ <<<"$(sample_cgroup)"
started_ns="$(date +%s%N)"
kubectl --namespace "${LOADGEN_NAMESPACE}" exec --stdin "${CAPACITY_LOADGEN_RESOURCE}" -- \
  python3 - --requests "${CAPACITY_REQUESTS}" \
  --run-id "${CAPACITY_RUN_ID}" \
  --resource-profile "${CAPACITY_RESOURCE_PROFILE}" \
  --agent "${CAPACITY_AGENT_ID}" \
  --route-ids-json "${CAPACITY_ROUTE_IDS_JSON}" \
  --runtime-count "${CAPACITY_RUNTIME_COUNT}" \
  --idle-seconds "${CAPACITY_IDLE_SECONDS}" \
  --request-concurrency "${CAPACITY_REQUEST_CONCURRENCY}" \
  --request-duration-seconds "${CAPACITY_REQUEST_DURATION_SECONDS}" \
  --request-rate "${CAPACITY_REQUEST_RATE}" \
  --sse-concurrency "${CAPACITY_SSE_CONCURRENCY}" \
  --target-concurrency-per-runtime "${CAPACITY_TARGET_CONCURRENCY_PER_RUNTIME}" \
  --sse-chunks "${CAPACITY_SSE_CHUNKS}" \
  --sse-delay-ms "${CAPACITY_SSE_DELAY_MS}" \
  < tests/e2e_capacity.py >"${LOAD_RESULT}"
completed_ns="$(date +%s%N)"
read -r memory_after memory_peak_after cpu_after pids_after fds_after <<<"$(sample_cgroup)"

cat "${LOAD_RESULT}"
echo "Gateway cgroup: elapsed_ns=$((completed_ns - started_ns)) memory_before=${memory_before} memory_after=${memory_after} memory_peak_before=${memory_peak_before} memory_peak_after=${memory_peak_after} cpu_delta_usec=$((cpu_after - cpu_before)) pids_after=${pids_after} fds_after=${fds_after}"
