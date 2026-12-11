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
usage: bash deploy/agent-core.sh --config deploy/config/<environment>.yaml [-- INSTALL_ARGS...]

Builds and pushes mboxctrl, mboxplatform-dispatcher, and mboxgw, increments their rollout
revisions, then installs the selected MagicBox environment once. Extra arguments
after -- are passed to deploy/install.sh.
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

expected = {
    "mboxplatform-controller-manager": "controller",
    "mboxplatform-dispatcher": "dispatcher",
    "mboxgw": "apisix",
}
images = {}
documents = yaml.safe_load_all(Path(sys.argv[1]).read_text(encoding="utf-8"))
for document in documents:
    if not isinstance(document, dict) or document.get("kind") != "Deployment":
        continue
    name = document.get("metadata", {}).get("name")
    if name not in expected:
        continue
    containers = document["spec"]["template"]["spec"]["containers"]
    container = next(
        (item for item in containers if item.get("name") == expected[name]),
        None,
    )
    if container is None:
        raise SystemExit(
            f"ERROR: rendered Deployment {name} has no {expected[name]} container"
        )
    images[name] = container["image"]

missing = [name for name in expected if name not in images]
if missing:
    raise SystemExit(
        "ERROR: rendered manifest is missing Deployments: " + ", ".join(missing)
    )
print("\t".join(images[name] for name in expected))
PY
)"

IFS=$'\t' read -r DEPLOYED_CONTROLLER_IMAGE DEPLOYED_DISPATCHER_IMAGE DEPLOYED_GATEWAY_IMAGE <<<"$DEPLOYED_IMAGES"
[[ "$DEPLOYED_CONTROLLER_IMAGE" == "$CONTROLLER_IMAGE" ]] \
  || die "image mismatch: build=$CONTROLLER_IMAGE deploy=$DEPLOYED_CONTROLLER_IMAGE; update images.controller in $CONFIG_PATH"
[[ "$DEPLOYED_DISPATCHER_IMAGE" == "$DISPATCHER_IMAGE" ]] \
  || die "image mismatch: build=$DISPATCHER_IMAGE deploy=$DEPLOYED_DISPATCHER_IMAGE; update images.dispatcher in $CONFIG_PATH"
[[ "$DEPLOYED_GATEWAY_IMAGE" == "$GATEWAY_IMAGE" ]] \
  || die "image mismatch: build=$GATEWAY_IMAGE deploy=$DEPLOYED_GATEWAY_IMAGE; update images.gateway in $CONFIG_PATH"

echo "==> Build and push MagicBox core images: mboxctrl, mboxplatform-dispatcher, mboxgw"
bash "$MBOX_ROOT/images/scripts/build.sh" controller dispatcher gateway

TEMP_CONFIG="$TEMP_DIR/$CONFIG_NAME"
cp -- "$CONFIG_PATH" "$TEMP_CONFIG"
REVISION_CHANGE="$("$PYTHON_BIN" - "$TEMP_CONFIG" <<'PY'
import re
import sys
from pathlib import Path

path = Path(sys.argv[1])
lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
targets = ("controller", "dispatcher", "gateway")
changes = {}
inside_rollout = False

for index, line in enumerate(lines):
    if re.match(r"^rollout_revisions:\s*(?:#.*)?(?:\r?\n)?$", line):
        inside_rollout = True
        continue
    if inside_rollout and line and not line[0].isspace():
        break
    if not inside_rollout:
        continue
    match = re.match(
        r"^(\s+)(controller|dispatcher|gateway):(\s*)([\"']?)([^\"'\s#]+)([\"']?)(\s*(?:#.*)?(?:\r?\n)?)$",
        line,
    )
    if not match:
        continue
    name = match.group(2)
    if match.group(4) != match.group(6):
        raise SystemExit(f"ERROR: rollout_revisions.{name} has mismatched quotes")
    revision_match = re.match(r"^(.*?)(\d+)$", match.group(5))
    if not revision_match:
        raise SystemExit(
            f"ERROR: rollout_revisions.{name} must end with a numeric sequence"
        )
    prefix, sequence = revision_match.groups()
    old_revision = match.group(5)
    new_revision = f"{prefix}{str(int(sequence) + 1).zfill(len(sequence))}"
    lines[index] = (
        f"{match.group(1)}{name}:{match.group(3)}{match.group(4)}"
        f"{new_revision}{match.group(6)}{match.group(7)}"
    )
    changes[name] = (old_revision, new_revision)

missing = [name for name in targets if name not in changes]
if missing:
    raise SystemExit(
        "ERROR: rollout revisions not found: "
        + ", ".join(f"rollout_revisions.{name}" for name in missing)
    )

path.write_text("".join(lines), encoding="utf-8", newline="")
print("\t".join(value for name in targets for value in changes[name]))
PY
)"

IFS=$'\t' read -r \
  OLD_CONTROLLER NEW_CONTROLLER \
  OLD_DISPATCHER NEW_DISPATCHER \
  OLD_GATEWAY NEW_GATEWAY <<<"$REVISION_CHANGE"
echo "==> Deploy controller revision $OLD_CONTROLLER -> $NEW_CONTROLLER"
echo "==> Deploy dispatcher revision $OLD_DISPATCHER -> $NEW_DISPATCHER"
echo "==> Deploy gateway revision $OLD_GATEWAY -> $NEW_GATEWAY"
OUTPUT_DIR="$MBOX_ROOT/deploy/rendered/${CONFIG_NAME%.*}"
bash "$MBOX_ROOT/deploy/install.sh" \
  --config "$TEMP_CONFIG" \
  --output-dir "$OUTPUT_DIR" \
  "${INSTALL_ARGS[@]}"

# Persist revisions only after install.sh succeeds. A failed install leaves the
# original deployment config untouched so the next run retries the same update.
cp -- "$TEMP_CONFIG" "$CONFIG_PATH"
echo "==> Updated $CONFIG_PATH controller=$NEW_CONTROLLER dispatcher=$NEW_DISPATCHER gateway=$NEW_GATEWAY"
