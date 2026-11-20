# shellcheck shell=bash disable=SC2034
# Shared by every script: configuration, paths, endpoints and small helpers. Source it, don't run it.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=config.env
source "${ROOT}/config.env"
case "$DEMO_LANG" in
  en|es) ;;
  *) echo "DEMO_LANG must be en or es (got '${DEMO_LANG}')" >&2; exit 2 ;;
esac

# The cluster's kubeconfig is never ~/.kube/config: kind, kubectl and helm all use this one.
export KUBECONFIG="${SECRETS_DIR}/kube/config"
DEMO_DIR="$(dirname "$ROOT")/${DEMO_FOLDER_NAME}"    # next to the clone, never inside it
RUN_DIR="${ROOT}/.run"
CACHE_DIR="${ROOT}/.cache"
SKILLS_CACHE="${CACHE_DIR}/agent-skills"
WHEELS_CACHE="${CACHE_DIR}/wheels"
CTX="kind-${CLUSTER_NAME}"

SR_URL="http://localhost:18081"
REST_URL="http://localhost:18090/kafka/v3"
CMF_URL="http://127.0.0.1:9876/cmf"
CLUSTER_ID="YWlEZXZEZW1vQ2x1c3Rlcg"                  # pinned on the KRaftController (platform/cp/platform.yaml)
BOOTSTRAP_INTERNAL="kafka.confluent.svc.cluster.local:9071"
FLINK_ENV="demo-env"
# Host ports published by kind (platform/kind-config.yaml).
DEMO_PORTS="30092 30093 30094 30095 18081 18083 18090 9876 19021"
LEGACY_SERVICES="checkout-service mobile-gateway partner-api"

k() { kubectl --context "$CTX" "$@"; }
kafka_tool() { k -n "$NAMESPACE" exec kafka-0 -c kafka -- "$@" --bootstrap-server "$BOOTSTRAP_INTERNAL"; }
rest() { curl -sf -u "$KAFKA_REST_AUTH" "$@"; }

log()  { printf '\n\033[1m==> %s\033[0m  (+%ss)\n' "$*" "$SECONDS"; }
info() { printf '    %s\n' "$*"; }
warn() { printf '    \033[33mWARNING:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# Checks: ok/fail print a line each; finish_checks exits non-zero if any failed.
CHECK_FAILURES=0
ok()   { printf '    \033[32m✔\033[0m %s\n' "$*"; }
fail() { printf '    \033[31m✘\033[0m %s\n' "$*"; CHECK_FAILURES=$((CHECK_FAILURES + 1)); }
check() { local msg="$1"; shift; if "$@" >/dev/null 2>&1; then ok "$msg"; else fail "$msg"; fi; }
# expect <message if true> <message if false> <command...>
expect() { local good="$1" bad="$2"; shift 2; if "$@" >/dev/null 2>&1; then ok "$good"; else fail "$bad"; fi; }
# words <text>: the text on one line (for lists in messages).
words() { printf '%s' "$*" | tr '\n' ' ' | sed 's/ *$//'; }
finish_checks() {   # $1 = what was checked
  echo
  if (( CHECK_FAILURES == 0 )); then printf '\033[32m%s: all checks passed.\033[0m\n' "$1"
  else printf '\033[31m%s: %s check(s) failed.\033[0m\n' "$1" "$CHECK_FAILURES"; exit 1; fi
}

# Loads the demo passwords (created by deploy.sh). Exits if they don't exist yet.
load_secrets() {
  [[ -f "${SECRETS_DIR}/secrets.env" ]] || die "No credentials in ${SECRETS_DIR}: run ./deploy.sh first."
  # shellcheck disable=SC1091
  source "${SECRETS_DIR}/secrets.env"
  export KAFKA_REST_AUTH="admin:${ADMIN_PASSWORD}"
}

# render_secrets <template>: the template with the three passwords filled in, on stdout.
render_secrets() {
  # shellcheck disable=SC2016
  envsubst '${ADMIN_PASSWORD} ${MCP_AGENT_PASSWORD} ${FRAUD_APP_PASSWORD}' < "$1"
}

# The legacy producers' Python environment (.run/venv), also used by deploy.sh's Kafka access check.
ensure_producers_venv() {
  local venv="${RUN_DIR}/venv"
  "${venv}/bin/python" -c 'import confluent_kafka' 2>/dev/null && return 0
  info "creating the legacy producers' Python environment (${venv})"
  mkdir -p "$RUN_DIR"; rm -rf "$venv"
  python3 -m venv "$venv"
  # Public PyPI, ignoring any pip.conf: a corporate index needs a login that expires.
  PIP_CONFIG_FILE=/dev/null "${venv}/bin/pip" install -q --disable-pip-version-check \
    -r "${ROOT}/seed/common/producers/checkout-service/requirements.txt"
}

cluster_exists() { kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; }

# Prints --help text: the comment block at the top of the calling script, without the leading "# ".
usage() { awk 'NR == 1 {next} /^#/ {sub(/^# ?/, ""); print; next} {exit}' "$0"; }
