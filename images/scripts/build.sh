#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then usage build; exit 0; fi
load_release_config
select_targets "$@"
validate_build

build_target() {
  local target="$1" context dockerfile image
  local -a args=(--platform "$platform")
  target_spec "$target"
  case "$target" in
    controller|dispatcher)
      [[ -z "${GO_BASE_IMAGE:-}" ]] || args+=(--build-arg "GO_IMAGE=$GO_BASE_IMAGE")
      [[ -z "${DISTROLESS_BASE_IMAGE:-}" ]] || args+=(--build-arg "DISTROLESS_IMAGE=$DISTROLESS_BASE_IMAGE")
      [[ -z "${GO_PROXY:-}" ]] || args+=(--build-arg "GOPROXY=$GO_PROXY")
      [[ -z "${GO_SUMDB:-}" ]] || args+=(--build-arg "GOSUMDB=$GO_SUMDB")
      ;;
    gateway)
      [[ -z "${APISIX_BASE_IMAGE:-}" ]] || args+=(--build-arg "APISIX_IMAGE=$APISIX_BASE_IMAGE")
      ;;
    monitor)
      [[ -z "${PYTHON_BASE_IMAGE:-}" ]] || args+=(--build-arg "PYTHON_IMAGE=$PYTHON_BASE_IMAGE")
      [[ -z "${KUBECTL_BASE_IMAGE:-}" ]] || args+=(--build-arg "KUBECTL_IMAGE=$KUBECTL_BASE_IMAGE")
      ;;
    manager-agent)
      args+=(--build-arg "AGENT_BASE_IMAGE=$AGENT_BASE_IMAGE" --build-arg "AGENT_ENTRYPOINT=$AGENT_ENTRYPOINT")
      ;;
  esac
  printf '\n==> %s → %s\n' "$target" "$image"
  run_container build "${args[@]}" -f "$(container_path "$dockerfile")" -t "$image" "$(container_path "$context")" || return
  if [[ "$target" == manager-agent ]]; then
    MSYS2_ARG_CONV_EXCL='*' CONTAINER_TOOL="$container_tool" \
      MBOX_MANAGER_IMAGE_AGENT_COMMAND="$AGENT_ENTRYPOINT" \
      MBOX_MANAGER_IMAGE_PYTHON=/opt/mbox/venv/bin/python \
      bash "$repo_root/manager/scripts/check-runtime-image.sh" "$image" || return
  fi
}

build_selected() {
  local target
  for target in "${targets[@]}"; do build_target "$target" || return; done
  if [[ "$push" == true ]]; then
    for target in "${targets[@]}"; do
      target_spec "$target"
      run_container push "$image" || return
    done
  fi
}

record_dir="$(mktemp -d "$release_dir/build.XXXXXXXX")"
printf 'Build log: %s/build.log\n' "$record_dir"
build_selected 2>&1 | tee "$record_dir/build.log" || exit $?
write_record "$record_dir/images.tsv.tmp" "${targets[@]}"
mv -- "$record_dir/images.tsv.tmp" "$record_dir/images.tsv"
printf 'Image record: %s/images.tsv\n' "$record_dir"
