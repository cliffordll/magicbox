#!/usr/bin/env bash

set -Eeuo pipefail

APISIX_ADMIN_URL="${APISIX_ADMIN_URL:-http://127.0.0.1:9180}"

if [[ -z "${APISIX_ADMIN_KEY:-}" ]]; then
  echo "ERROR: APISIX_ADMIN_KEY is required" >&2
  exit 1
fi

curl --fail --silent --show-error \
  --header "X-API-KEY: ${APISIX_ADMIN_KEY}" \
  "${APISIX_ADMIN_URL}/apisix/admin/routes"
echo
