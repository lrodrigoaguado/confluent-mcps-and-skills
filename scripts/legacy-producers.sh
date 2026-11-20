#!/usr/bin/env bash
# The payments team's three legacy services (checkout-service, mobile-gateway, partner-api): the
# platform's "production traffic", writing JSON to payments.raw from this laptop, in the background
# (they survive closing the terminal, not a reboot). reset.sh starts them and cleanup.sh stops them;
# use this script only to bring them back mid-demo without a reset.
#
# Usage: scripts/legacy-producers.sh start|stop|status
#
# They run the code in seed/common/producers/, the same code the agent finds in the demo folder, as
# processes named legacy-<service>. Logs in .run/<service>.log.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
VENV="${RUN_DIR}/venv"

pid_of() { pgrep -f "^legacy-$1( |$)" | head -n 1; }

start() {
  load_secrets
  ensure_producers_venv
  # A password-protected external listener: the services authenticate like any other client.
  export KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:30092" KAFKA_SECURITY_PROTOCOL="SASL_PLAINTEXT" \
         KAFKA_SASL_MECHANISM="PLAIN" KAFKA_SASL_USERNAME="fraud-app" KAFKA_SASL_PASSWORD="$FRAUD_APP_PASSWORD"
  local s
  for s in $LEGACY_SERVICES; do
    if [[ -n "$(pid_of "$s")" ]]; then info "${s}: already running"; continue; fi
    # exec -a: ps shows legacy-<service>, so nobody mistakes it for an app under development.
    # Started from .run/, so nothing ties it to the demo folder.
    # Only nohup goes to the background, with every stream redirected: nothing holds the caller's output.
    (
      cd "$RUN_DIR" || exit 1
      nohup bash -c "exec -a legacy-${s} '${VENV}/bin/python' -u '${ROOT}/seed/common/producers/${s}/app.py'" \
        < /dev/null > "${RUN_DIR}/${s}.log" 2>&1 &
    )
  done
  sleep 3
  status >/dev/null || { tail -n 5 "${RUN_DIR}"/*.log >&2; die "a legacy producer exited at start-up (logs above, in ${RUN_DIR}/)"; }
  info "legacy producers running: $(for s in $LEGACY_SERVICES; do printf '%s ' "legacy-${s}"; done)"
}

stop() {
  local s p
  for s in $LEGACY_SERVICES; do
    p="$(pid_of "$s")"
    [[ -n "$p" ]] && kill "$p" && info "${s}: stopped"
  done
  return 0
}

status() {
  local s bad=0
  for s in $LEGACY_SERVICES; do
    if [[ -n "$(pid_of "$s")" ]]; then info "${s}: running (pid $(pid_of "$s"))"; else info "${s}: NOT running"; bad=1; fi
  done
  return "$bad"
}

case "${1:-}" in
  start)  start ;;
  stop)   stop ;;
  status) status ;;
  -h|--help) usage ;;
  *) usage >&2; exit 2 ;;
esac
