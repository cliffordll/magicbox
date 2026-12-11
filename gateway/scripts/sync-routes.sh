#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
APISIX_ADMIN_URL="${APISIX_ADMIN_URL:-http://127.0.0.1:9180}"
TRAFFIC_POLICY_FILE="${TRAFFIC_POLICY_FILE:-${PROJECT_DIR}/config/traffic-policy.json}"
RENDERED_ROUTE="$(mktemp)"

cleanup() {
  rm -f "${RENDERED_ROUTE}"
}
trap cleanup EXIT

if [[ -z "${APISIX_ADMIN_KEY:-}" ]]; then
  echo "APISIX_ADMIN_KEY is required" >&2
  exit 1
fi

put_route() {
  local route_id="$1"
  local route_file="$2"

  echo "Syncing APISIX route ${route_id}"
  curl --fail --silent --show-error \
    --request PUT \
    --header "X-API-KEY: ${APISIX_ADMIN_KEY}" \
    --header "Content-Type: application/json" \
    --data-binary "@${route_file}" \
    "${APISIX_ADMIN_URL}/apisix/admin/routes/${route_id}"
  echo
}

put_plugin_metadata() {
  local plugin_name="$1"
  local metadata_file="$2"

  echo "Syncing APISIX plugin metadata ${plugin_name}"
  curl --fail --silent --show-error \
    --request PUT \
    --header "X-API-KEY: ${APISIX_ADMIN_KEY}" \
    --header "Content-Type: application/json" \
    --data-binary "@${metadata_file}" \
    "${APISIX_ADMIN_URL}/apisix/admin/plugin_metadata/${plugin_name}"
  echo
}

render_args=(
  "${PROJECT_DIR}/config/routes/agent-business.json"
  "${TRAFFIC_POLICY_FILE}"
)
if [[ -n "${DISPATCHER_UPSTREAM:-}" ]]; then
  render_args+=(--upstream "${DISPATCHER_UPSTREAM}")
fi
if [[ -n "${TRAFFIC_COUNTER_GROUP:-}" ]]; then
  render_args+=(--counter-group "${TRAFFIC_COUNTER_GROUP}")
fi
"${PYTHON_BIN:-python3}" "${PROJECT_DIR}/scripts/render-route.py" "${render_args[@]}" > "${RENDERED_ROUTE}"

# Remove the legacy credential-injecting route before adding business routes.
# 404 is success on fresh installations and repeated synchronization.
for obsolete_route in mbox-agent-lifecycle mbox-agent-stream; do
  if ! legacy_delete_status="$(
    curl --silent --show-error \
      --output /dev/null \
      --write-out '%{http_code}' \
      --request DELETE \
      --header "X-API-KEY: ${APISIX_ADMIN_KEY}" \
      "${APISIX_ADMIN_URL}/apisix/admin/routes/${obsolete_route}"
  )"; then
    echo "ERROR: failed to delete legacy APISIX route ${obsolete_route}" >&2
    exit 1
  fi

  case "$legacy_delete_status" in
    200|404)
      ;;
    *)
      echo "ERROR: deleting legacy APISIX route returned HTTP ${legacy_delete_status}" >&2
      exit 1
      ;;
  esac

done

put_plugin_metadata \
  "opentelemetry" \
  "${PROJECT_DIR}/config/plugin-metadata/opentelemetry.json"
put_route "mbox-agent-business" "${RENDERED_ROUTE}"
