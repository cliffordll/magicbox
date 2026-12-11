#!/usr/bin/env bash

set -Eeuo pipefail
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
MBOX_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"
CONFIG_PATH=""
INSTALL_ARGS=()

die() {
  echo "ERROR: $*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
usage: bash deploy/agent-all.sh --config deploy/config/<environment>.yaml [-- INSTALL_ARGS...]

Reuses explicitly configured Agent base images and builds missing ones from
source, then builds and pushes both MagicBox Agent worker images, increments
rollout_revisions.worker_pod once, then installs the selected MagicBox environment.
Extra arguments after -- are passed to deploy/install.sh.
EOF
}

while (($# > 0)); do
  case "$1" in
    --config)
      (($# >= 2)) || die "--config requires a path"
      CONFIG_PATH="$2"
      shift 2
      ;;
    --)
      shift
      INSTALL_ARGS=("$@")
      break
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
done

[[ -n "$CONFIG_PATH" ]] || die "--config is required"
command -v "$PYTHON_BIN" >/dev/null 2>&1 || die "required command not found: $PYTHON_BIN"
command -v mktemp >/dev/null 2>&1 || die "required command not found: mktemp"

if [[ "$CONFIG_PATH" != /* ]]; then
  CONFIG_PATH="$PWD/$CONFIG_PATH"
fi
CONFIG_DIR="$(cd -- "$(dirname -- "$CONFIG_PATH")" 2>/dev/null && pwd)" \
  || die "deployment config directory not found: $(dirname -- "$CONFIG_PATH")"
CONFIG_PATH="$CONFIG_DIR/$(basename -- "$CONFIG_PATH")"
[[ -f "$CONFIG_PATH" ]] || die "deployment config not found: $CONFIG_PATH"

# shellcheck source=../images/scripts/common.sh
source "$MBOX_ROOT/images/scripts/common.sh"
load_release_config
[[ "$push" == "true" ]] || die "images/config.env must set PUSH=true for deployment"

TEMP_DIR="$(mktemp -d)"
cleanup() {
  [[ -n "${TEMP_DIR:-}" && -d "$TEMP_DIR" ]] && rm -rf -- "$TEMP_DIR"
}
trap cleanup EXIT

CONFIG_NAME="$(basename -- "$CONFIG_PATH")"
CURRENT_RENDER_DIR="$TEMP_DIR/current"
bash "$MBOX_ROOT/deploy/render.sh" "$CONFIG_PATH" "$CURRENT_RENDER_DIR" >/dev/null

DEPLOYED_IMAGES="$("$PYTHON_BIN" - "$CURRENT_RENDER_DIR/mbox.yaml" <<'PY'
import sys
from pathlib import Path

import yaml

documents = yaml.safe_load_all(Path(sys.argv[1]).read_text(encoding="utf-8"))
for document in documents:
    if isinstance(document, dict) and document.get("kind") == "WorkerPool":
        print(document["spec"]["managerImage"])
        print(document["spec"]["nginxImage"])
        break
else:
    raise SystemExit("ERROR: rendered manifest does not contain a WorkerPool")
PY
)"

mapfile -t DEPLOYED_IMAGE_LIST <<<"$DEPLOYED_IMAGES"
DEPLOYED_MANAGER_IMAGE="${DEPLOYED_IMAGE_LIST[0]:-}"
DEPLOYED_NGINX_IMAGE="${DEPLOYED_IMAGE_LIST[1]:-}"

if [[ "$DEPLOYED_MANAGER_IMAGE" != "$MANAGER_AGENT_IMAGE" ]]; then
  die "image mismatch: build=$MANAGER_AGENT_IMAGE deploy=$DEPLOYED_MANAGER_IMAGE; update images.manager in $CONFIG_PATH"
fi
if [[ "$DEPLOYED_NGINX_IMAGE" != "$WORKER_NGINX_IMAGE" ]]; then
  die "image mismatch: build=$WORKER_NGINX_IMAGE deploy=$DEPLOYED_NGINX_IMAGE; update images.nginx in $CONFIG_PATH"
fi

export AGENT_BASE_IMAGE AGENT_ENTRYPOINT
bash "$MBOX_ROOT/images/scripts/preflight.sh" manager-agent
[[ -n "${AGENT_UI_IMAGE:-}" ]] || die "Set AGENT_UI_IMAGE to the frontend image"
[[ "$WORKER_NGINX_IMAGE" == */* ]] || die "Set a registry path for WORKER_NGINX_IMAGE"
run_container info >/dev/null
run_container build --platform "$platform" -f "$(container_path "$MBOX_ROOT/manager/nginx/Dockerfile.worker")" \
  --build-arg "AGENT_UI_IMAGE=$AGENT_UI_IMAGE" -t "$WORKER_NGINX_IMAGE" "$(container_path "$MBOX_ROOT/manager")"
bash "$MBOX_ROOT/images/scripts/build.sh" manager-agent
run_container push "$WORKER_NGINX_IMAGE"

TEMP_CONFIG="$TEMP_DIR/$CONFIG_NAME"
cp -- "$CONFIG_PATH" "$TEMP_CONFIG"
REVISION_CHANGE="$("$PYTHON_BIN" - "$TEMP_CONFIG" <<'PY'
import re
import sys
from pathlib import Path

path = Path(sys.argv[1])
lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
inside_rollout = False
old_revision = ""
new_revision = ""

for index, line in enumerate(lines):
    if re.match(r"^rollout_revisions:\s*(?:#.*)?(?:\r?\n)?$", line):
        inside_rollout = True
        continue
    if inside_rollout and line and not line[0].isspace():
        break
    if not inside_rollout:
        continue
    match = re.match(
        r"^(\s+worker_pod:\s*)([\"']?)([^\"'\s#]+)([\"']?)(\s*(?:#.*)?(?:\r?\n)?)$",
        line,
    )
    if not match:
        continue
    if match.group(2) != match.group(4):
        raise SystemExit("ERROR: rollout_revisions.worker_pod has mismatched quotes")
    revision_match = re.match(r"^(.*?)(\d+)$", match.group(3))
    if not revision_match:
        raise SystemExit(
            "ERROR: rollout_revisions.worker_pod must end with a numeric sequence"
        )
    prefix, sequence = revision_match.groups()
    old_revision = match.group(3)
    incremented = str(int(sequence) + 1).zfill(len(sequence))
    new_revision = f"{prefix}{incremented}"
    lines[index] = (
        f"{match.group(1)}{match.group(2)}{new_revision}"
        f"{match.group(4)}{match.group(5)}"
    )
    break

if not new_revision:
    raise SystemExit("ERROR: rollout_revisions.worker_pod not found")

path.write_text("".join(lines), encoding="utf-8", newline="")
print(f"{old_revision}\t{new_revision}")
PY
)"

IFS=$'\t' read -r OLD_REVISION NEW_REVISION <<<"$REVISION_CHANGE"
echo "==> Deploy worker_pod revision $OLD_REVISION -> $NEW_REVISION"
OUTPUT_DIR="$MBOX_ROOT/deploy/rendered/${CONFIG_NAME%.*}"
bash "$MBOX_ROOT/deploy/install.sh" \
  --config "$TEMP_CONFIG" \
  --output-dir "$OUTPUT_DIR" \
  "${INSTALL_ARGS[@]}"

# Persist the revision only after install.sh succeeds. If install.sh partially
# applies and then fails, rerunning uses the same next revision.
cp -- "$TEMP_CONFIG" "$CONFIG_PATH"
echo "==> Updated $CONFIG_PATH worker_pod=$NEW_REVISION"
