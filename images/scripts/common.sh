#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
IMAGES_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd -P)"
repo_root="$(cd -- "$IMAGES_ROOT/.." && pwd -P)"
config_file="${IMAGE_RELEASE_CONFIG:-$IMAGES_ROOT/config.env}"

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

load_release_config() {
  if [[ -f "$config_file" ]]; then
    # Local, trusted Bash configuration.
    # shellcheck source=/dev/null
    source "$config_file"
  elif [[ -n "${IMAGE_RELEASE_CONFIG:-}" ]]; then
    die "config not found: $config_file"
  fi

  repo_root="${MBOX_SOURCE:-$repo_root}"
  build_root="${BUILD_ROOT:-$IMAGES_ROOT/builds}"
  [[ "$repo_root" == /* ]] || repo_root="$IMAGES_ROOT/$repo_root"
  [[ "$build_root" == /* ]] || build_root="$IMAGES_ROOT/$build_root"
  repo_root="$(cd -- "$repo_root" && pwd -P)" || die "MagicBox source directory not found"
  container_tool="${CONTAINER_TOOL:-docker}"
  registry="${REGISTRY:-}"
  registry="${registry%/}"
  tag="${TAG:-dev}"
  release_id="${RELEASE_ID:-$tag}"
  push="${PUSH:-false}"
  allow_dirty="${ALLOW_DIRTY:-true}"
  min_free_gb="${MIN_FREE_GB:-0}"
  platform="${PLATFORM:-linux/amd64}"

  [[ "$tag" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "invalid TAG"
  [[ "$release_id" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]*$ ]] || die "invalid RELEASE_ID"
  [[ "$min_free_gb" =~ ^(0|[1-9][0-9]{0,5})$ ]] || die "invalid MIN_FREE_GB"
  [[ "$platform" =~ ^linux/[A-Za-z0-9_]+(/[A-Za-z0-9_]+)?$ ]] || die "PLATFORM must be a single Linux platform"
  [[ "$push" == true || "$push" == false ]] || die "PUSH must be true or false"
  [[ "$allow_dirty" == true || "$allow_dirty" == false ]] || die "ALLOW_DIRTY must be true or false"
  release_dir="$build_root/releases/$release_id"

  local prefix="${registry:+$registry/}"
  CONTROLLER_IMAGE="${CONTROLLER_IMAGE:-${prefix}mboxctrl:$tag}"
  DISPATCHER_IMAGE="${DISPATCHER_IMAGE:-${prefix}mboxdisp:$tag}"
  GATEWAY_IMAGE="${GATEWAY_IMAGE:-${prefix}mboxgw:$tag}"
  MONITOR_IMAGE="${MONITOR_IMAGE:-${prefix}mboxmonitor:$tag}"
  MANAGER_MOCK_IMAGE="${MANAGER_MOCK_IMAGE:-${prefix}mboxmgr:$tag}"
  WORKER_NGINX_IMAGE="${WORKER_NGINX_IMAGE:-${prefix}mboxmgr-nginx:$tag}"
  MANAGER_AGENT_IMAGE="${MANAGER_AGENT_IMAGE:-${prefix}mbox-mgr:$tag}"
}

usage() {
  printf '%s\n' "Usage: bash images/scripts/$1.sh [all|core|worker|controller|dispatcher|gateway|monitor|manager-mock|worker-nginx|manager-agent]..."
}

select_targets() {
  targets=()
  local selection target
  local -a expanded
  if (( $# == 0 )); then set -- all; fi
  for selection in "$@"; do
    case "$selection" in
      all) expanded=(controller dispatcher gateway monitor manager-mock worker-nginx) ;;
      core) expanded=(controller dispatcher gateway monitor) ;;
      worker) expanded=(manager-mock worker-nginx) ;;
      controller|dispatcher|gateway|monitor|manager-mock|worker-nginx|manager-agent)
        expanded=("$selection") ;;
      *) die "unknown image target: $selection" ;;
    esac
    for target in "${expanded[@]}"; do
      case " ${targets[*]} " in
        *" $target "*) ;;
        *) targets+=("$target") ;;
      esac
    done
  done
}

target_spec() {
  case "$1" in
    controller) context=platform; dockerfile=Dockerfile.controller; image="$CONTROLLER_IMAGE" ;;
    dispatcher) context=platform; dockerfile=Dockerfile.dispatcher; image="$DISPATCHER_IMAGE" ;;
    gateway) context=gateway; dockerfile=Dockerfile; image="$GATEWAY_IMAGE" ;;
    monitor) context=monitor; dockerfile=Dockerfile; image="$MONITOR_IMAGE" ;;
    manager-mock) context=manager; dockerfile=Dockerfile; image="$MANAGER_MOCK_IMAGE" ;;
    worker-nginx) context=manager; dockerfile=nginx/Dockerfile; image="$WORKER_NGINX_IMAGE" ;;
    manager-agent) context=manager; dockerfile="$IMAGES_ROOT/Dockerfile.manager-agent"; image="$MANAGER_AGENT_IMAGE" ;;
  esac
  context="$repo_root/$context"
  [[ "$dockerfile" == /* ]] || dockerfile="$context/$dockerfile"
}

run_container() {
  # Keep container paths intact when calling a Windows executable from Git Bash.
  MSYS2_ARG_CONV_EXCL='*' "$container_tool" "$@"
}

container_path() {
  if [[ "$OSTYPE" == msys* ]]; then
    cygpath -am -- "$1"
  else
    printf '%s\n' "$1"
  fi
}

validate_build() {
  local target seen=" " prefix
  for target in "${targets[@]}"; do
    target_spec "$target"
    [[ -f "$dockerfile" ]] || die "Dockerfile not found: $dockerfile"
    [[ "$image" != -* && "$image" != *[[:space:]]* && "$image" != *@* ]] || die "invalid output tag: $image"
    [[ "$seen" != *" $image "* ]] || die "multiple targets use the tag $image"
    seen+="$image "
    if [[ "$push" == true ]]; then
      prefix="${image%%/*}"
      [[ "$image" == */* && ( "$prefix" == *.* || "$prefix" == *:* || "$prefix" == localhost ) ]] \
        || die "PUSH=true requires a registry hostname in the output tag: $image"
    fi

    if [[ "$target" == manager-agent ]]; then
      [[ -n "${AGENT_BASE_IMAGE:-}" && "${AGENT_BASE_IMAGE}" != "$image" ]] \
        || die "AGENT_BASE_IMAGE must identify the Agent image and differ from the output tag"
      [[ "${AGENT_ENTRYPOINT:-}" == /* && "${AGENT_ENTRYPOINT}" != *[[:space:]]* ]] \
        || die "AGENT_ENTRYPOINT must be the absolute path of an executable in the Agent image"
    fi
  done
  if [[ "$allow_dirty" == false ]] && git -C "$repo_root" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    [[ -z "$(git -C "$repo_root" status --porcelain)" ]] || die "MagicBox has uncommitted changes"
  fi
  command -v "$container_tool" >/dev/null 2>&1 || die "container tool not found: $container_tool"
  run_container info >/dev/null
  mkdir -p -- "$release_dir"
  if (( min_free_gb > 0 )); then
    local available_kb
    available_kb="$(df -Pk "$build_root" | awk 'NR == 2 { print $4 }')"
    [[ "$available_kb" =~ ^[0-9]+$ ]] || die "could not determine free space in $build_root"
    (( available_kb >= min_free_gb * 1024 * 1024 )) || die "less than ${min_free_gb} GiB free in $build_root"
  fi
}

write_record() {
  local output="$1"
  shift
  local target inspection
  {
    printf 'release_id=%s\nplatform=%s\nrecorded_at=%s\n' "$release_id" "$platform" "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if git -C "$repo_root" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
      printf 'checkout_commit=%s\n' "$(git -C "$repo_root" rev-parse HEAD)"
      if [[ -n "$(git -C "$repo_root" status --porcelain)" ]]; then
        printf 'checkout_dirty=true\n'
      else
        printf 'checkout_dirty=false\n'
      fi
    fi
    printf '\ntarget\timage\timage_id\trepository_digests\n'
    for target in "$@"; do
      target_spec "$target"
      inspection="$(run_container image inspect --format '{{.Id}}{{"\t"}}{{json .RepoDigests}}' "$image")" || return 1
      printf '%s\t%s\t%s\n' "$target" "$image" "$inspection"
    done
  } > "$output"
}
