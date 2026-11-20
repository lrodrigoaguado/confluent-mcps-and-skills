#!/usr/bin/env bash
# Removes the demo from this laptop: stops every process the demo can start (the legacy producers and
# whatever the agent started from the demo folder) and deletes the kind cluster "ai-dev" with
# everything in it. Then checks that no cluster, process or listening port is left.
# By default it keeps the credentials, the caches and the demo folder.
#
# Usage: ./cleanup.sh [--purge] [--delete-demo-folder] [--help]
#   --purge                also delete local state: the credentials and kubeconfig (SECRETS_DIR),
#                          the tooling caches (.cache/) and the runtime files (.run/)
#   --delete-demo-folder   also delete the demo folder (what the agent built in the last run)
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/scripts/lib/common.sh"
source "${ROOT}/scripts/lib/processes.sh"
purge="" demo_folder=""
for arg in "$@"; do
  case "$arg" in
    --purge) purge=1 ;;
    --delete-demo-folder) demo_folder=1 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

log "Stopping the demo's processes"
stop_demo_processes

log "Deleting the kind cluster '${CLUSTER_NAME}'"
if cluster_exists; then kind delete cluster --name "$CLUSTER_NAME"; else info "no cluster '${CLUSTER_NAME}'"; fi

if [[ -n "$purge" ]]; then
  log "Deleting local state"
  for d in "$SECRETS_DIR" "$CACHE_DIR" "$RUN_DIR"; do
    [[ -e "$d" ]] && rm -rf "$d" && info "deleted ${d}"
  done
fi
if [[ -n "$demo_folder" ]]; then
  log "Deleting the demo folder"
  if [[ -e "$DEMO_DIR" || -L "$DEMO_DIR" ]]; then rm -rf "$DEMO_DIR" && info "deleted ${DEMO_DIR}"; fi
fi

log "Checks"
expect "no kind cluster '${CLUSTER_NAME}'" "kind cluster '${CLUSTER_NAME}' still exists" test -z "$(kind get clusters 2>/dev/null | grep -x "$CLUSTER_NAME")"
left="$(leftover_processes)"
expect "no demo processes running" "demo processes still running: $(words "$left")" test -z "$left"
busy=""
for p in $DEMO_PORTS; do if lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1; then busy="$busy $p"; fi; done
expect "no listener on the demo ports (${DEMO_PORTS})" "still listening on:${busy}" test -z "$busy"
finish_checks "Cleanup"
[[ -n "$demo_folder" ]] || echo "Kept: ${DEMO_DIR} (--delete-demo-folder removes it)."
