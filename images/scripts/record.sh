#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then usage record; exit 0; fi
load_release_config
select_targets "$@"
mkdir -p -- "$release_dir"
record_dir="$(mktemp -d "$release_dir/inspect.XXXXXXXX")"
write_record "$record_dir/images.tsv.tmp" "${targets[@]}"
mv -- "$record_dir/images.tsv.tmp" "$record_dir/images.tsv"
printf 'Local image record: %s/images.tsv\n' "$record_dir"
