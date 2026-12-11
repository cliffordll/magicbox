#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${NAMESPACE:-mboxgateway-system}"
export DISPATCHER_UPSTREAM=mock-dispatcher.mboxgateway-test.svc.cluster.local:80
APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY:-dev-only-mboxgw-admin-key}"
HELM_BIN="${HELM:-helm}"
ADMIN_FORWARD_PID=""

cleanup() {
  for pid in $(jobs -pr); do
    kill "${pid}" 2>/dev/null || true
  done
  kubectl --namespace "${NAMESPACE}" scale statefulset mboxgw-etcd \
    --replicas=1 >/dev/null 2>&1 || true
  kubectl --namespace mboxgateway-test scale deployment mock-dispatcher \
    --replicas=1 >/dev/null 2>&1 || true
  "${HELM_BIN}" upgrade --install mboxgw deploy/mboxgw \
    --namespace "${NAMESPACE}" \
    --values deploy/mboxgw/values-dev.yaml \
    --post-renderer scripts/helm-post-renderer.sh \
    --wait >/dev/null 2>&1 || true
}
trap cleanup EXIT

cd "${PROJECT_DIR}"
chmod +x scripts/helm-post-renderer.sh
make deps HELM="${HELM_BIN}"
"${HELM_BIN}" upgrade --install mboxgw deploy/mboxgw \
  --namespace "${NAMESPACE}" \
  --create-namespace \
  --values deploy/mboxgw/values-dev.yaml \
  --values deploy/mboxgw/values-ha-test.yaml \
  --post-renderer scripts/helm-post-renderer.sh \
  --wait \
  --timeout 5m
bash scripts/deploy-mock.sh

replicas="$(kubectl --namespace "${NAMESPACE}" get deployment mboxgw --output jsonpath='{.spec.replicas}')"
max_unavailable="$(kubectl --namespace "${NAMESPACE}" get deployment mboxgw --output jsonpath='{.spec.strategy.rollingUpdate.maxUnavailable}')"
max_surge="$(kubectl --namespace "${NAMESPACE}" get deployment mboxgw --output jsonpath='{.spec.strategy.rollingUpdate.maxSurge}')"
min_available="$(kubectl --namespace "${NAMESPACE}" get pdb mboxgw --output jsonpath='{.spec.minAvailable}')"
[[ "${replicas}" == 2 ]]
[[ "${max_unavailable}" == 0 ]]
[[ "${max_surge}" == 1 ]]
[[ "${min_available}" == 1 ]]

start_admin_forward() {
  if [[ -n "${ADMIN_FORWARD_PID}" ]]; then
    kill "${ADMIN_FORWARD_PID}" 2>/dev/null || true
    wait "${ADMIN_FORWARD_PID}" 2>/dev/null || true
  fi
  kubectl --namespace "${NAMESPACE}" port-forward service/mboxgw-admin 19180:9180 >/tmp/mboxgw-ha-admin-port-forward.log 2>&1 &
  ADMIN_FORWARD_PID="$!"
  local ready=false
  for _ in {1..40}; do
    if curl --silent --output /dev/null http://127.0.0.1:19180/apisix/admin/routes; then
      ready=true
      break
    fi
    sleep 0.25
  done
  if [[ "${ready}" != true ]]; then
    echo "Admin port-forward did not become ready" >&2
    exit 1
  fi
}

start_admin_forward
APISIX_ADMIN_URL=http://127.0.0.1:19180 \
  APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
  TRAFFIC_POLICY_FILE="${PROJECT_DIR}/config/traffic-policy-dev.json" \
  bash scripts/sync-routes.sh >/dev/null

probe() {
  kubectl --namespace mboxgateway-test exec --stdin deployment/mboxgw-ha-probe -- \
    python3 - < tests/e2e_ha_probe.py
}

probe
mapfile -t old_pod_ips < <(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --output jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}'
)
[[ "${#old_pod_ips[@]}" -eq 2 ]]
stream_pids=()
stream_logs=()
for index in "${!old_pod_ips[@]}"; do
  stream_log="/tmp/mboxgw-ha-stream-${index}.log"
  stream_logs+=("${stream_log}")
  kubectl --namespace mboxgateway-test exec --stdin deployment/mboxgw-ha-probe -- \
    env TARGET_HOST="${old_pod_ips[${index}]}" python3 - \
    < tests/e2e_ha_long_stream.py >"${stream_log}" 2>&1 &
  stream_pids+=("$!")
done

streams_started=false
for _ in {1..80}; do
  streams_started=true
  for stream_log in "${stream_logs[@]}"; do
    if ! grep --fixed-strings --quiet started "${stream_log}"; then
      streams_started=false
      break
    fi
  done
  if [[ "${streams_started}" == true ]]; then
    break
  fi
  sleep 0.25
done
if [[ "${streams_started}" != true ]]; then
  echo "long SSE probes did not start" >&2
  exit 1
fi

old_uids="$(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --output jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}' | sort
)"
kubectl --namespace "${NAMESPACE}" rollout restart deployment/mboxgw
kubectl --namespace "${NAMESPACE}" rollout status deployment/mboxgw --timeout=5m &
rollout_pid="$!"

successes=0
failures=0
while kill -0 "${rollout_pid}" 2>/dev/null; do
  if probe; then
    successes=$((successes + 1))
  else
    failures=$((failures + 1))
  fi
  sleep 0.2
done
wait "${rollout_pid}"
probe
for index in "${!stream_pids[@]}"; do
  wait "${stream_pids[${index}]}"
  grep --fixed-strings --quiet completed "${stream_logs[${index}]}"
done

new_uids="$(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --output jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}' | sort
)"
[[ "${old_uids}" != "${new_uids}" ]]
[[ "${successes}" -gt 0 ]]
[[ "${failures}" -eq 0 ]]
echo "gateway ha e2e: two replicas, PDB, long SSE drain and zero-downtime rollout passed (${successes} probes)"

victim_pod="$(
  kubectl --namespace "${NAMESPACE}" get pods \
    --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
    --sort-by=.metadata.creationTimestamp \
    --output jsonpath='{.items[0].metadata.name}'
)"
victim_uid="$(
  kubectl --namespace "${NAMESPACE}" get pod "${victim_pod}" \
    --output jsonpath='{.metadata.uid}'
)"
kubectl --namespace "${NAMESPACE}" delete pod "${victim_pod}" \
  --grace-period=0 --force --wait=false

pod_failure_successes=0
pod_failure_failures=0
pod_recovered=false
for _ in {1..160}; do
  if probe; then
    pod_failure_successes=$((pod_failure_successes + 1))
  else
    pod_failure_failures=$((pod_failure_failures + 1))
  fi
  ready_replicas="$(
    kubectl --namespace "${NAMESPACE}" get deployment mboxgw \
      --output jsonpath='{.status.readyReplicas}'
  )"
  current_uids="$(
    kubectl --namespace "${NAMESPACE}" get pods \
      --selector app.kubernetes.io/name=apisix,app.kubernetes.io/instance=mboxgw \
      --output jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}'
  )"
  pod_failure_probes=$((pod_failure_successes + pod_failure_failures))
  if [[ "${ready_replicas}" == 2 ]] \
    && [[ "${pod_failure_probes}" -ge 10 ]] \
    && ! grep --fixed-strings --quiet "${victim_uid}" <<<"${current_uids}"; then
    pod_recovered=true
    break
  fi
  sleep 0.25
done
[[ "${pod_recovered}" == true ]]
[[ "${pod_failure_successes}" -gt 0 ]]
[[ "${pod_failure_failures}" -eq 0 ]]
echo "gateway ha e2e: forced pod failure recovered with zero downtime (${pod_failure_successes} probes)"

kubectl --namespace mboxgateway-test scale deployment mock-dispatcher --replicas=2
kubectl --namespace mboxgateway-test rollout status deployment/mock-dispatcher --timeout=2m
old_dispatcher_targets="$(
  kubectl --namespace mboxgateway-test get endpoints mock-dispatcher \
    --output jsonpath='{range .subsets[*].addresses[*]}{.targetRef.name}{"\n"}{end}' | sort
)"
[[ "$(grep --count . <<<"${old_dispatcher_targets}")" -eq 2 ]]

kubectl --namespace mboxgateway-test rollout restart deployment/mock-dispatcher
kubectl --namespace mboxgateway-test rollout status deployment/mock-dispatcher --timeout=2m &
dispatcher_rollout_pid="$!"
dispatcher_successes=0
dispatcher_failures=0
dispatcher_rollout_done=false
for _ in {1..160}; do
  if probe; then
    dispatcher_successes=$((dispatcher_successes + 1))
  else
    dispatcher_failures=$((dispatcher_failures + 1))
  fi
  if [[ "${dispatcher_rollout_done}" != true ]] \
    && ! kill -0 "${dispatcher_rollout_pid}" 2>/dev/null; then
    wait "${dispatcher_rollout_pid}"
    dispatcher_rollout_done=true
  fi
  dispatcher_probes=$((dispatcher_successes + dispatcher_failures))
  if [[ "${dispatcher_rollout_done}" == true ]] && [[ "${dispatcher_probes}" -ge 10 ]]; then
    break
  fi
  sleep 0.2
done
[[ "${dispatcher_rollout_done}" == true ]]
[[ "${dispatcher_successes}" -ge 10 ]]
[[ "${dispatcher_failures}" -eq 0 ]]
new_dispatcher_targets="$(
  kubectl --namespace mboxgateway-test get endpoints mock-dispatcher \
    --output jsonpath='{range .subsets[*].addresses[*]}{.targetRef.name}{"\n"}{end}' | sort
)"
[[ "$(grep --count . <<<"${new_dispatcher_targets}")" -eq 2 ]]
for old_target in ${old_dispatcher_targets}; do
  if grep --fixed-strings --quiet "${old_target}" <<<"${new_dispatcher_targets}"; then
    echo "Dispatcher endpoint target was not replaced: ${old_target}" >&2
    exit 1
  fi
done
echo "gateway ha e2e: Dispatcher endpoints rolled with zero downtime (${dispatcher_successes} probes)"

kubectl --namespace "${NAMESPACE}" scale statefulset mboxgw-etcd --replicas=0
kubectl --namespace "${NAMESPACE}" wait --for=delete pod/mboxgw-etcd-0 --timeout=2m
etcd_outage_successes=0
etcd_outage_failures=0
for _ in {1..20}; do
  if probe; then
    etcd_outage_successes=$((etcd_outage_successes + 1))
  else
    etcd_outage_failures=$((etcd_outage_failures + 1))
  fi
  sleep 0.25
done
[[ "${etcd_outage_failures}" -eq 0 ]]

kubectl --namespace "${NAMESPACE}" scale statefulset mboxgw-etcd --replicas=1
kubectl --namespace "${NAMESPACE}" rollout status statefulset/mboxgw-etcd --timeout=3m
start_admin_forward
route_synced=false
for _ in {1..30}; do
  if APISIX_ADMIN_URL=http://127.0.0.1:19180 \
    APISIX_ADMIN_KEY="${APISIX_ADMIN_KEY}" \
    TRAFFIC_POLICY_FILE="${PROJECT_DIR}/config/traffic-policy-dev.json" \
    bash scripts/sync-routes.sh >/dev/null 2>&1; then
    route_synced=true
    break
  fi
  sleep 1
done
[[ "${route_synced}" == true ]]
probe
echo "gateway ha e2e: cached route survived etcd outage (${etcd_outage_successes} probes) and route sync recovered"
