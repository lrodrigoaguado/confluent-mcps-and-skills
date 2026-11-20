# shellcheck shell=bash
# Stops every process a demo run can leave on this laptop. Used by reset.sh and cleanup.sh.
# Source after common.sh.

# The working directory of a process (empty if it is gone or not ours).
proc_cwd() { lsof -a -p "$1" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p'; }

# Prints the pids of the processes the agent can leave behind: Java (Kafka Streams, Maven builds)
# and Python (migrated producers) whose working directory or command line is inside the demo folder.
# The agent's pid files in <folder>/.run/ are not needed to find them.
# Never matches claude, node (the MCP servers), shells or the editor: only java and python.
agent_pids() {
  local pid comm args cwd
  while read -r pid comm args; do
    [[ "$pid" == "$$" ]] && continue
    case "${comm##*/}" in
      java|python|python3|python3.*|Python) ;;
      *) continue ;;
    esac
    case "$args" in
      *"${DEMO_DIR}/"*) echo "$pid"; continue ;;
    esac
    cwd="$(proc_cwd "$pid")"
    case "${cwd}/" in
      "${DEMO_DIR}/"*) echo "$pid" ;;
    esac
  done < <(ps -axo pid=,comm=,args=)
}

# The legacy producers, by the name they run under (exec -a legacy-<service>).
legacy_pids() { pgrep -f '^legacy-(checkout-service|mobile-gateway|partner-api)( |$)' || true; }

# kill_and_wait <description> <pid>...: SIGTERM, then SIGKILL after 10 s.
kill_and_wait() {
  local what="$1"; shift
  (( $# > 0 )) || return 0
  info "stopping ${what}: $(ps -o pid=,args= -p "$(IFS=,; echo "$*")" 2>/dev/null | cut -c1-110 | tr '\n' ';' | sed 's/;$//; s/;/; /g')"
  kill "$@" 2>/dev/null || true
  local _ alive
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    alive=""
    for p in "$@"; do kill -0 "$p" 2>/dev/null && alive="$alive $p"; done
    [[ -z "$alive" ]] && return 0
    sleep 1
  done
  # shellcheck disable=SC2086
  kill -9 $alive 2>/dev/null || true
}

# Stops the legacy producers and everything the agent started. Prints what it stopped.
stop_demo_processes() {
  local pids
  pids="$(legacy_pids)"
  # shellcheck disable=SC2086
  kill_and_wait "the legacy producers" $pids
  rm -f "${RUN_DIR}"/*.pid
  pids="$(agent_pids | sort -u)"
  # shellcheck disable=SC2086
  kill_and_wait "processes from the demo folder" $pids
  # A Claude Code (or Bob) session left open in the folder would keep working on the old state.
  local p
  for p in $(pgrep -x claude 2>/dev/null || true); do
    case "$(proc_cwd "$p")/" in
      "${DEMO_DIR}/"*) warn "a Claude Code session (pid ${p}) is open in ${DEMO_DIR}: close it and start a new one after the reset" ;;
    esac
  done
}

# Prints any demo process still running (used by the final checks).
leftover_processes() { { legacy_pids; agent_pids; } | sort -u; }
