#!/usr/bin/env bash

set -Eeuo pipefail

PYTHON_BIN="${PYTHON_BIN:-python3}"
KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
KUBECTL_ARGS=()

die() { echo "ERROR: $*" >&2; exit 1; }

usage() {
  cat <<'EOF'
usage:
  bash deploy/runtime.sh [--context NAME] list [QUERY]
  bash deploy/runtime.sh [--context NAME] inspect SELECTOR
  bash deploy/runtime.sh [--context NAME] shell SELECTOR
  bash deploy/runtime.sh [--context NAME] logs SELECTOR [--tail N] [--stream all|stdout|stderr]

SELECTOR may be a runtime_id, agent_id, agent_slug, display name, or Worker Pod name.
shell and logs require the selector to resolve to exactly one Runtime.
EOF
}

while (($# > 0)); do
  case "$1" in
    --context)
      (($# >= 2)) || die "--context requires a value"
      KUBECTL_ARGS+=(--context "$2"); shift 2 ;;
    --kubeconfig)
      (($# >= 2)) || die "--kubeconfig requires a path"
      KUBECTL_ARGS+=(--kubeconfig "$2"); shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) break ;;
  esac
done

(($# > 0)) || { usage; exit 1; }
ACTION="$1"; shift
case "$ACTION" in list|inspect|shell|logs) ;; *) die "unknown action: $ACTION" ;; esac

command -v "$PYTHON_BIN" >/dev/null 2>&1 || die "required command not found: $PYTHON_BIN"
command -v "$KUBECTL_BIN" >/dev/null 2>&1 || die "required command not found: $KUBECTL_BIN"
command -v mktemp >/dev/null 2>&1 || die "required command not found: mktemp"

SELECTOR=""
TAIL=200
STREAM=all
if [[ "$ACTION" == "list" ]]; then
  (($# <= 1)) || die "list accepts at most one QUERY"
  SELECTOR="${1:-}"
else
  (($# > 0)) || die "$ACTION requires a SELECTOR"
  SELECTOR="$1"; shift
  while (($# > 0)); do
    case "$1" in
      --tail)
        (($# >= 2)) || die "--tail requires a value"
        TAIL="$2"; shift 2 ;;
      --stream)
        (($# >= 2)) || die "--stream requires a value"
        STREAM="$2"; shift 2 ;;
      *) die "unknown argument: $1" ;;
    esac
  done
fi

[[ "$TAIL" =~ ^[0-9]+$ ]] || die "--tail must be a non-negative integer"
case "$STREAM" in all|stdout|stderr) ;; *) die "--stream must be all, stdout, or stderr" ;; esac

TEMP_DIR="$(mktemp -d)"
cleanup() { [[ -d "${TEMP_DIR:-}" ]] && rm -rf -- "$TEMP_DIR"; }
trap cleanup EXIT

"$KUBECTL_BIN" "${KUBECTL_ARGS[@]}" get agents -o json >"$TEMP_DIR/agents.json"
"$KUBECTL_BIN" "${KUBECTL_ARGS[@]}" get agentruntimes -o json >"$TEMP_DIR/runtimes.json"
"$KUBECTL_BIN" "${KUBECTL_ARGS[@]}" get pods -A -o json >"$TEMP_DIR/pods.json"

MATCHES="$TEMP_DIR/matches.tsv"
"$PYTHON_BIN" - "$TEMP_DIR" "$SELECTOR" >"$MATCHES" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
query = sys.argv[2].casefold()
agents = {}
for item in json.loads((root / "agents.json").read_text(encoding="utf-8"))["items"]:
    spec = item.get("spec", {})
    agents[item["metadata"]["name"]] = (
        spec.get("agentSlug", ""), spec.get("displayName", "")
    )

pod_namespaces = {}
for item in json.loads((root / "pods.json").read_text(encoding="utf-8"))["items"]:
    pod_namespaces.setdefault(item["metadata"]["name"], item["metadata"]["namespace"])

rows = []
for item in json.loads((root / "runtimes.json").read_text(encoding="utf-8"))["items"]:
    runtime_id = item["metadata"]["name"]
    spec, status = item.get("spec", {}), item.get("status", {})
    agent_id = spec.get("agentRef", "")
    slug, display_name = agents.get(agent_id, ("", ""))
    worker = status.get("workerPodName", "")
    fields = (
        runtime_id, agent_id, slug, display_name, status.get("phase", ""),
        worker, pod_namespaces.get(worker, ""),
    )
    if not query or any(query in value.casefold() for value in fields):
        rows.append(fields)

for row in sorted(rows):
    print("\x1f".join(value.replace("\x1f", " ").replace("\n", " ") for value in row))
PY

print_matches() {
  printf '%-30s %-34s %-20s %-20s %-12s %-28s %s\n' \
    "RUNTIME" "AGENT" "SLUG" "NAME" "PHASE" "WORKER" "NAMESPACE"
  while IFS=$'\x1f' read -r runtime agent slug display phase worker namespace; do
    printf '%-30s %-34s %-20s %-20s %-12s %-28s %s\n' \
      "$runtime" "$agent" "${slug:--}" "${display:--}" "${phase:--}" "${worker:--}" "${namespace:--}"
  done <"$MATCHES"
}

MATCH_COUNT="$(wc -l <"$MATCHES" | tr -d ' ')"
if [[ "$ACTION" == "list" || "$ACTION" == "inspect" ]]; then
  print_matches
  [[ "$MATCH_COUNT" != "0" ]] || die "no Runtime matched: ${SELECTOR:-<all>}"
  if [[ "$ACTION" == "inspect" && "$MATCH_COUNT" == "1" ]]; then
    IFS=$'\x1f' read -r runtime _agent _slug _display _phase _worker _namespace <"$MATCHES"
    echo
    echo "Runtime directory: /var/lib/mboxmgr/runtimes/$runtime"
    echo "Enter: bash deploy/runtime.sh shell $runtime"
    echo "Logs:  bash deploy/runtime.sh logs $runtime --tail 200"
  fi
  exit 0
fi

[[ "$MATCH_COUNT" != "0" ]] || die "no Runtime matched: $SELECTOR"
if [[ "$MATCH_COUNT" != "1" ]]; then
  print_matches >&2
  die "selector matched $MATCH_COUNT Runtimes; use an exact runtime_id"
fi

IFS=$'\x1f' read -r RUNTIME_ID AGENT_ID _slug _display _phase WORKER_POD WORKER_NAMESPACE <"$MATCHES"
[[ -n "$WORKER_POD" && -n "$WORKER_NAMESPACE" ]] \
  || die "Runtime $RUNTIME_ID is not currently assigned to a Worker Pod"

if [[ "$ACTION" == "shell" ]]; then
  "$KUBECTL_BIN" "${KUBECTL_ARGS[@]}" -n "$WORKER_NAMESPACE" exec -it \
    "$WORKER_POD" -c manager -- bash -lc '
      cd -- "$1"
      export MBOX_RUNTIME_ID="$2"
      export MBOX_AGENT_ID="$3"
      export MBOX_WORKER_POD="$4"
      printf "Runtime : %s\nAgent   : %s\nWorker  : %s\nPath    : %s\n" \
        "$MBOX_RUNTIME_ID" "$MBOX_AGENT_ID" "$MBOX_WORKER_POD" "$PWD"
      export PS1="[runtime:$MBOX_RUNTIME_ID] \\u@\\h:\\w\\$ "
      exec bash --norc -i
    ' _ "/var/lib/mboxmgr/runtimes/$RUNTIME_ID" "$RUNTIME_ID" "$AGENT_ID" "$WORKER_POD"
  exit
fi

"$KUBECTL_BIN" "${KUBECTL_ARGS[@]}" -n "$WORKER_NAMESPACE" exec \
  "$WORKER_POD" -c manager -- hmctl runtime logs "$AGENT_ID" "$RUNTIME_ID" \
  --tail "$TAIL" --stream "$STREAM"
