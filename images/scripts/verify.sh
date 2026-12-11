#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
  usage verify
  echo "       bash images/scripts/verify.sh --cluster [BUILD_RECORD]"
  exit 0
fi
load_release_config

if [[ "${1:-}" == --cluster ]]; then
  (( $# <= 2 )) || die "pass at most one build record"
  if [[ -n "${2:-}" ]]; then cat -- "$2"; fi
  kube=("${KUBECTL:-kubectl}")
  [[ -z "${KUBE_CONTEXT:-}" ]] || kube+=(--context "$KUBE_CONTEXT")
  for namespace in "${PLATFORM_NAMESPACE:-mboxplatform-system}" \
    "${GATEWAY_NAMESPACE:-mboxgateway-system}" "${MONITOR_NAMESPACE:-mboxmonitor-system}" \
    "${WORKER_NAMESPACE:-mbox-agent-runtime}"; do
    "${kube[@]}" get pods -n "$namespace" \
      -o 'custom-columns=NAME:.metadata.name,PHASE:.status.phase,IMAGE:.spec.containers[*].image,IMAGE_IDS:.status.containerStatuses[*].imageID'
  done
  exit 0
fi

select_targets "$@"
for target in "${targets[@]}"; do
  target_spec "$target"
  printf '%s\n' "$target"
  run_container image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}} {{json .RepoDigests}}' "$image"
done
