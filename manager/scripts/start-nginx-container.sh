#!/bin/sh
# Keep LF line endings: this file is executed directly as a container entrypoint.
set -eu

workspace="${MBOX_MANAGER_WORKSPACE:-/var/lib/mboxmgr}"
nginx_workspace="${workspace}/nginx"
mkdir -p "${nginx_workspace}/logs" "${nginx_workspace}/temp"
export MBOX_MANAGER_NGINX_LISTEN="${MBOX_MANAGER_NGINX_PORT:-8090}"
export MBOX_MANAGER_UI_ROOT="${MBOX_MANAGER_UI_ROOT:-/usr/share/nginx/html}"
export MBOX_MANAGER_CLIENT_MAX_BODY_SIZE="${MBOX_MANAGER_CLIENT_MAX_BODY_SIZE:-3072m}"

export MBOX_MANAGER_IDAM_UPSTREAM="${MBOX_MANAGER_IDAM_UPSTREAM:-http://127.0.0.1:32101}"
MBOX_MANAGER_DNS_RESOLVER="${MBOX_MANAGER_DNS_RESOLVER:-}"
if [ -z "${MBOX_MANAGER_DNS_RESOLVER}" ]; then
    MBOX_MANAGER_DNS_RESOLVER="$(awk '$1 == "nameserver" { print $2; exit }' /etc/resolv.conf)"
fi
case "${MBOX_MANAGER_DNS_RESOLVER}" in
    ""|*[!0-9A-Fa-f:.]*)
        echo "MBOX_MANAGER_DNS_RESOLVER must be an IPv4 or IPv6 address." >&2
        exit 2
        ;;
esac
export MBOX_MANAGER_DNS_RESOLVER

envsubst '${MBOX_MANAGER_NGINX_LISTEN} ${MBOX_MANAGER_UPSTREAM} ${MBOX_MANAGER_IDAM_UPSTREAM} ${MBOX_MANAGER_DNS_RESOLVER} ${MBOX_MANAGER_WORKSPACE} ${MBOX_MANAGER_UI_ROOT} ${MBOX_MANAGER_CLIENT_MAX_BODY_SIZE}' \
    < /etc/nginx/templates/nginx.conf.template \
    > "${nginx_workspace}/nginx.conf"

if [ "${1:-}" = "run" ]; then
    exec nginx -p "${nginx_workspace}/" -c nginx.conf -g "daemon off;"
fi
exec "$@"
