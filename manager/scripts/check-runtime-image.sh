#!/usr/bin/env bash
set -euo pipefail

image=${1:-}
container_tool=${CONTAINER_TOOL:-docker}
python_bin=${MBOX_MANAGER_IMAGE_PYTHON:-python}

if [[ -z "$image" ]]; then
  echo "usage: $0 IMAGE" >&2
  exit 2
fi

agent_command=${MBOX_MANAGER_IMAGE_AGENT_COMMAND:?"Set MBOX_MANAGER_IMAGE_AGENT_COMMAND to the Agent entrypoint inside the image"}

contract=$("$container_tool" image inspect \
  --format '{{ index .Config.Labels "manager.mbox.local/manager-runtime-contract" }}' "$image")
if [[ "$contract" != "v1" ]]; then
  echo "image $image does not declare manager.mbox.local/manager-runtime-contract=v1" >&2
  exit 1
fi

"$container_tool" run --rm -i --entrypoint "$python_bin" \
  -e "MBOX_MANAGER_IMAGE_AGENT_COMMAND=$agent_command" "$image" - <<'PY'
import os
from pathlib import Path
import shutil

for command in ("mboxmgr", "mmctl"):
    if shutil.which(command) is None:
        raise SystemExit(f"missing command: {command}")
agent_command = Path(os.environ["MBOX_MANAGER_IMAGE_AGENT_COMMAND"])
if not agent_command.is_file():
    raise SystemExit(f"missing Agent Process command: {agent_command}")
PY

"$container_tool" run --rm --entrypoint "$python_bin" "$image" \
  -m venv --system-site-packages /tmp/mboxmgr-contract-venv
"$container_tool" run --rm --entrypoint mmctl "$image" --version
echo "MagicBox Manager runtime image contract v1 passed: $image"
