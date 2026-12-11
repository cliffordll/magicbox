#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then usage preflight; exit 0; fi
load_release_config
select_targets "$@"
validate_build
printf 'Preflight passed: %s (%s)\n' "${targets[*]}" "$platform"
