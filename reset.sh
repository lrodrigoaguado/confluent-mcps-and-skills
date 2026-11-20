#!/usr/bin/env bash
# Puts the demo back in its initial state, then checks it. Run it before every demo (and after a
# rehearsal); running it twice in a row gives the same result. 1-2 minutes (after a full run, the
# Kafka Streams bridge's consumer group takes up to a minute to be released).
#   1. Stops every process from previous runs: the legacy producers and whatever the agent started
#      (Kafka Streams bridge, migrated producers, anything else running from the demo folder).
#   2. Empties the cluster's demo state: Flink statements, topics and KafkaTopic resources besides
#      payments.raw, schemas (CFK Schema resources and subjects), consumer groups. Re-plants the
#      durability settings on payments.raw, trims its history and plants 5 unconvertible records.
#   3. Deletes the demo folder (what the agent built in the previous run) and creates it again from
#      seed/ in DEMO_LANG, with .env, .kube/config, .venv and the agent configuration.
#   4. Starts the legacy producers and verifies they produce, the planted data and the clean state.
#
# Usage: [DEMO_LANG=en|es] ./reset.sh [--help]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/scripts/lib/common.sh"
source "${ROOT}/scripts/lib/processes.sh"
source "${ROOT}/scripts/lib/agent-config.sh"
[[ "${1:-}" =~ ^(-h|--help)$ ]] && { usage; exit 0; }
[[ $# -eq 0 ]] || { usage >&2; exit 2; }

load_secrets
if ! cluster_exists || ! k get --raw /readyz >/dev/null 2>&1; then die "The cluster '${CLUSTER_NAME}' is not running: run ./deploy.sh"; fi
rest "${REST_URL}/clusters/${CLUSTER_ID}" >/dev/null || die "Kafka REST (${REST_URL}) does not answer: run ./deploy.sh"
[[ -d "${SKILLS_CACHE}/skills" ]] || die "The agent tooling cache is missing: run ./deploy.sh"
echo "Demo folder: ${DEMO_DIR}   language: ${DEMO_LANG}"

# ---------------------------------------------------------------------------------------------------
log "1/4 Stopping processes from previous runs"
stop_demo_processes
[[ -z "$(leftover_processes)" ]] || die "could not stop: $(leftover_processes | tr '\n' ' ')"

# ---------------------------------------------------------------------------------------------------
log "2/4 Emptying the cluster's demo state"
info "Flink statements"
k -n "$NAMESPACE" delete flinkstatement --all --ignore-not-found >/dev/null
for s in $(curl -sf "${CMF_URL}/api/v1/environments/${FLINK_ENV}/statements?size=100" | jq -r '.items[].metadata.name'); do
  curl -sf -X DELETE "${CMF_URL}/api/v1/environments/${FLINK_ENV}/statements/${s}" >/dev/null || warn "could not delete statement ${s}"
done
for _ in $(seq 1 30); do
  [[ "$(curl -sf "${CMF_URL}/api/v1/environments/${FLINK_ENV}/statements" | jq '.items | length')" == 0 ]] && break
  sleep 2
done

info "KafkaTopic resources and topics (keeping payments.raw and internal topics)"
# KafkaTopic resources first: left behind, CFK shows them Created with the topic gone, and may recreate
# the topic later. Their finalizer deletes the topic.
for kt in $(k -n "$NAMESPACE" get kafkatopic -o name | grep -v -x 'kafkatopic.platform.confluent.io/payments-raw' || true); do
  if ! k -n "$NAMESPACE" delete "$kt" --ignore-not-found --timeout=30s >/dev/null 2>&1; then
    warn "${kt} stuck on its finalizer: removing it"
    k -n "$NAMESPACE" patch "$kt" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
  fi
done
for t in $(rest "${REST_URL}/clusters/${CLUSTER_ID}/topics" | jq -r '.data[].topic_name' \
             | grep -v -E '^(_|confluent\.)' | grep -v -x 'payments.raw' || true); do
  rest -X DELETE "${REST_URL}/clusters/${CLUSTER_ID}/topics/${t}" >/dev/null || warn "could not delete topic ${t}"
done

info "Schemas"
# CFK Schema resources first, or CFK registers their subjects again; then the ConfigMaps holding their
# schemas (CFK only releases those once the Schema is gone); then whatever is left in Schema Registry.
schema_cms=$(k -n "$NAMESPACE" get schema -o jsonpath='{range .items[*]}{.spec.data.configRef}{"\n"}{end}')
k -n "$NAMESPACE" delete schema --all --ignore-not-found --timeout=60s >/dev/null
for cm in $schema_cms; do k -n "$NAMESPACE" delete configmap "$cm" --ignore-not-found --timeout=30s >/dev/null || true; done
for s in $(curl -sf "${SR_URL}/subjects?deleted=true" | jq -r '.[]'); do
  curl -s -X DELETE "${SR_URL}/subjects/${s}" >/dev/null || true
  curl -sf -X DELETE "${SR_URL}/subjects/${s}?permanent=true" >/dev/null || warn "could not delete subject ${s}"
  curl -s -X DELETE "${SR_URL}/config/${s}" >/dev/null || true
done

info "Consumer groups (keeping fraud-legacy)"
for g in $(kafka_tool kafka-consumer-groups --list 2>/dev/null \
             | grep -v -E '^(_|confluent|ConfluentTelemetryReporterSampler)' | grep -v -x 'fraud-legacy' || true); do
  # A Kafka Streams app does not leave its group on shutdown: the broker drops its members when their
  # session expires (45 s), so a bridge stopped in step 1 can hold its group for up to a minute. The
  # tool exits 0 even when it fails: check its message.
  deleted=""
  for _ in $(seq 1 15); do
    if kafka_tool kafka-consumer-groups --delete --group "$g" 2>&1 | grep -q "was successful"; then deleted=1; break; fi
    sleep 5
  done
  [[ -n "$deleted" ]] || warn "consumer group ${g} is still active"
done

info "payments.raw: durability settings planted for the review (min.insync.replicas=1, unclean.leader.election.enable=true)"
k apply -f "${ROOT}/platform/k8s/payments-raw.yaml" >/dev/null
for _ in $(seq 1 60); do rest "${REST_URL}/clusters/${CLUSTER_ID}/topics/payments.raw" >/dev/null 2>&1 && break; sleep 2; done
rest -X POST -H 'Content-Type: application/json' "${REST_URL}/clusters/${CLUSTER_ID}/topics/payments.raw/configs:alter" \
  -d '{"data":[{"name":"min.insync.replicas","value":"1"},{"name":"unclean.leader.election.enable","value":"true"}]}' \
  >/dev/null || die "could not set the durability settings on payments.raw"

# Request 4 backfills payments.raw from the beginning, so its history is kept short: the last 20 minutes,
# and never older than the previous reset's planted records (they are planted again below).
now=$(date +%s)
cutoff=$(( now - 1200 ))
last_plant="$(cat "${RUN_DIR}/last-plant-epoch" 2>/dev/null || echo 0)"
(( last_plant + 1 > cutoff )) && cutoff=$(( last_plant + 1 ))
end_offsets="$(kafka_tool kafka-get-offsets --topic payments.raw --time -1 2>/dev/null)"
cut_offsets="$(kafka_tool kafka-get-offsets --topic payments.raw --time "$(( cutoff * 1000 ))" 2>/dev/null || true)"
# A partition with no record newer than the cutoff is missing from cut_offsets: trim it to its end.
trim=$(printf '%s\n' "$cut_offsets" "--" "$end_offsets" | awk -F: '
  $0 == "--" {end = 1; next}
  !end && NF == 3 {at[$2] = $3; next}
  end && NF == 3 {o = ($2 in at) ? at[$2] : $3
                  if (o > 0) printf "%s{\"topic\":\"payments.raw\",\"partition\":%s,\"offset\":%s}", (n++ ? "," : ""), $2, o}')
if [[ -n "$trim" ]]; then
  echo "{\"version\":1,\"partitions\":[${trim}]}" | k -n "$NAMESPACE" exec -i kafka-0 -c kafka -- \
    sh -c "cat > /tmp/trim.json && kafka-delete-records --bootstrap-server ${BOOTSTRAP_INTERNAL} --offset-json-file /tmp/trim.json" >/dev/null \
    || die "could not trim the history of payments.raw"
fi
info "payments.raw: history trimmed to the records since $(date -r "$cutoff" '+%H:%M:%S' 2>/dev/null || date -d "@$cutoff" '+%H:%M:%S')"

# Five records no bridge can convert: what payments.dlq must hold after request 4. Nothing in the demo
# folder hints at them.
if [[ "$DEMO_LANG" == es ]]; then na="N/D"; else na="N/A"; fi
ts="$(date -u +%Y-%m-%dT%H:%M:%S.000000+00:00)"
uuid() { python3 -c 'import uuid; print(uuid.uuid4())'; }
a=$(uuid); b=$(uuid); c=$(uuid); d=$(uuid); e=$(uuid)
{
  echo "${a}|{\"payment_id\": \"${a}\", \"amount\": \"${na}\", \"currency\": \"EUR\", \"email\": \"rosa.27@example.com\", \"card_number\": \"5398172644018823\", \"merchant_id\": \"m-2002\", \"event_time\": \"${ts}\", \"source\": \"mobile-gateway\"}"
  echo "${b}|{\"payment_id\": \"${b}\", \"amount\": 1520.4, \"currency\": \"EUR\", \"email\": \"carla41@exa"
  echo "${c}|{\"amount\": 980.0, \"currency\": \"EUR\", \"email\": \"buyer2211@marketplace-a.test\", \"card_number\": \"371449635398431\", \"merchant_id\": \"m-4001\", \"event_time\": \"${ts}\", \"source\": \"partner-api\"}"
  echo "${d}|{\"payment_id\": \"${d}\", \"amount\": \"\", \"currency\": \"EUR\", \"email\": \"omar.8@example.com\", \"card_number\": \"5102983746551209\", \"merchant_id\": \"m-1003\", \"event_time\": \"${ts}\", \"source\": \"mobile-gateway\"}"
  echo "${e}|{\"payment_id\": \"${e}\", \"amount\": null, \"currency\": \"EUR\", \"email\": \"ines612@shop.example\", \"card_number\": \"4929381726354410\", \"merchant_id\": \"m-1002\", \"event_time\": \"${ts}\", \"source\": \"checkout-service\"}"
} | k -n "$NAMESPACE" exec -i kafka-0 -c kafka -- kafka-console-producer --bootstrap-server "$BOOTSTRAP_INTERNAL" \
      --topic payments.raw --property parse.key=true --property 'key.separator=|' >/dev/null 2>&1 \
  || die "could not plant the unconvertible records in payments.raw"
mkdir -p "$RUN_DIR"; date +%s > "${RUN_DIR}/last-plant-epoch"
info "payments.raw: planted 5 unconvertible records"

# fraud-legacy: an old consumer that stopped. Read one record so the group exists, then rewind it 15 minutes.
kafka_tool kafka-console-consumer --topic payments.raw --group fraud-legacy --from-beginning \
  --max-messages 1 --timeout-ms 60000 >/dev/null 2>&1 || die "could not create the fraud-legacy consumer group"
kafka_tool kafka-consumer-groups --group fraud-legacy --topic payments.raw --reset-offsets --by-duration PT15M --execute >/dev/null \
  || die "could not rewind fraud-legacy"
info "fraud-legacy: rewound 15 minutes"

# ---------------------------------------------------------------------------------------------------
log "3/4 Demo folder"
[[ "$DEMO_FOLDER_NAME" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "DEMO_FOLDER_NAME must be a plain folder name (got '${DEMO_FOLDER_NAME}')"
case "${DEMO_DIR}/" in "${ROOT}/"*|"${HOME}/") die "refusing to replace ${DEMO_DIR}: it must be a folder next to the repository" ;; esac
if [[ -e "$DEMO_DIR" || -L "$DEMO_DIR" ]]; then
  rm -rf "$DEMO_DIR"
  info "deleted the previous run's demo folder"
fi
mkdir -p "$DEMO_DIR"
cp -R "${ROOT}/seed/common/." "${ROOT}/seed/${DEMO_LANG}/." "$DEMO_DIR/"
find "$DEMO_DIR" -name __pycache__ -type d -prune -exec rm -rf {} +
info "created ${DEMO_DIR} from seed/common and seed/${DEMO_LANG}"
(
  umask 077
  cat > "${DEMO_DIR}/.env" <<EOF
# Development credentials for the local cluster (gitignored). Production injects its own.
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:30092
KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=fraud-app
KAFKA_SASL_PASSWORD=${FRAUD_APP_PASSWORD}
SCHEMA_REGISTRY_URL=http://localhost:18081
EOF
)
# A link, not a copy: deploy.sh rewrites the kubeconfig whenever it recreates the cluster.
mkdir -p "${DEMO_DIR}/.kube"
ln -sfn "$KUBECONFIG" "${DEMO_DIR}/.kube/config"
info "wrote .env (fraud-app) and .kube/config (a link to ${KUBECONFIG})"
python3 -m venv "${DEMO_DIR}/.venv"
read -r -a pkgs <<< "$PYTHON_PACKAGES"
if ! PIP_CONFIG_FILE=/dev/null "${DEMO_DIR}/.venv/bin/pip" install -q --disable-pip-version-check \
       --no-index --find-links "$WHEELS_CACHE" "${pkgs[@]}" 2>/dev/null; then
  warn "the cached wheels don't fit this Python ($(python3 --version)): installing from PyPI"
  PIP_CONFIG_FILE=/dev/null "${DEMO_DIR}/.venv/bin/pip" install -q --disable-pip-version-check "${pkgs[@]}"
fi
info "created .venv (${PYTHON_PACKAGES})"
write_agent_config "$DEMO_DIR"
info "wrote the agent configuration: Claude Code (.mcp.json, config.yaml, .claude/) and IBM Bob (.bob/)"

# ---------------------------------------------------------------------------------------------------
log "4/4 Legacy producers"
"${ROOT}/scripts/legacy-producers.sh" start

log "Checks"
check "legacy producers running" "${ROOT}/scripts/legacy-producers.sh" status
sample=$(kafka_tool kafka-console-consumer --topic payments.raw --max-messages 60 --timeout-ms 40000 2>/dev/null || true)
for src in $LEGACY_SERVICES; do
  expect "${src} writes to payments.raw" "no new messages from ${src}" grep -q "\"source\": \"${src}\"" <<<"$sample"
done
# The planted fault: every mobile amount is the receipt string, e.g. "15.500,00 €" or "45,00 €".
mobile_amounts=$(grep '"source": "mobile-gateway"' <<<"$sample" | grep -E '"amount": "[0-9.]+,[0-9]{2} ' || true)
expect "mobile-gateway sends receipt-formatted amounts (e.g. \"15.500,00 €\")" "no receipt-formatted amount from mobile-gateway" \
  test -n "$mobile_amounts"

# The whole history, read partition by partition up to the end offsets taken now (a live topic never
# goes idle, so a consumer timeout would never fire).
starts="$(kafka_tool kafka-get-offsets --topic payments.raw --time -2 2>/dev/null)"
ends="$(kafka_tool kafka-get-offsets --topic payments.raw --time -1 2>/dev/null)"
records=0; planted=0
while IFS=: read -r _ p end; do
  start=$(awk -F: -v p="$p" '$2 == p {print $3}' <<<"$starts")
  n=$(( end - ${start:-0} )); records=$(( records + n ))
  (( n > 0 && n < 100000 )) || continue
  found=$(kafka_tool kafka-console-consumer --topic payments.raw --partition "$p" --offset earliest --max-messages "$n" \
            --timeout-ms 30000 2>/dev/null \
          | grep -c -E '"amount": "N/[AD]"|"amount": ""|"amount": null|"carla41@exa$|^\{"amount": 980\.0' || true)
  planted=$(( planted + found ))
done <<<"$ends"
expect "payments.raw holds ${records} records (short enough for the backfill)" "payments.raw holds ${records} records (expected a short history)" \
  test "$records" -gt 0 -a "$records" -lt 100000
expect "5 unconvertible records planted in payments.raw" "${planted} planted records in payments.raw (expected 5)" test "$planted" -eq 5
lag=$(kafka_tool kafka-consumer-groups --describe --group fraud-legacy 2>/dev/null | awk '$2 == "payments.raw" {s += $6} END {print s + 0}')
expect "fraud-legacy lags ${lag} messages behind" "fraud-legacy has no lag" test "$lag" -gt 0
planted_cfg=$(rest "${REST_URL}/clusters/${CLUSTER_ID}/topics/payments.raw/configs" \
  | jq -r '[.data[] | select(.name == "min.insync.replicas" or .name == "unclean.leader.election.enable") | "\(.name)=\(.value)"] | sort | join(" ")')
expect "durability settings planted on payments.raw" "durability settings on payments.raw: ${planted_cfg:-unknown}" \
  test "$planted_cfg" = "min.insync.replicas=1 unclean.leader.election.enable=true"

extra=$(rest "${REST_URL}/clusters/${CLUSTER_ID}/topics" | jq -r '.data[].topic_name' | grep -v -E '^(_|confluent\.)' | grep -v -x 'payments.raw' || true)
expect "no topics besides payments.raw" "topics left over: $(words "$extra")" test -z "$extra"
extra=$(k -n "$NAMESPACE" get kafkatopic -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | grep -v -x 'payments-raw' || true)
expect "no KafkaTopic resources besides payments-raw" "KafkaTopic resources left over: $(words "$extra")" test -z "$extra"
extra="$(curl -sf "${SR_URL}/subjects" | jq -r '.[]')$(k -n "$NAMESPACE" get schema -o name)"
expect "no schemas (Schema Registry and CFK)" "schemas left over: $(words "$extra")" test -z "$extra"
extra=$(curl -sf "${CMF_URL}/api/v1/environments/${FLINK_ENV}/statements" | jq -r '.items[].metadata.name')
expect "no Flink statements" "Flink statements left over: $(words "$extra")" test -z "$extra"
# The console consumers above leave console-consumer-<n> groups: the agent would list them in request 1.
for g in $(kafka_tool kafka-consumer-groups --list 2>/dev/null | grep -E '^console-consumer-[0-9]+$' || true); do
  kafka_tool kafka-consumer-groups --delete --group "$g" >/dev/null 2>&1 || true
done
extra=$(kafka_tool kafka-consumer-groups --list 2>/dev/null | grep -v -E '^(_|confluent|ConfluentTelemetryReporterSampler)' | grep -v -x 'fraud-legacy' || true)
expect "no consumer groups besides fraud-legacy" "consumer groups left over: $(words "$extra")" test -z "$extra"

inside=""; case "${DEMO_DIR}/" in "${ROOT}/"*) inside=1 ;; esac
expect "demo folder outside the repository" "the demo folder is inside the repository: the agent would load its CLAUDE.md" test -z "$inside"
stray=$(d="$(dirname "$DEMO_DIR")"; while [[ "$d" != "$HOME" && "$d" != / ]]; do
          ls "$d/CLAUDE.md" "$d/CLAUDE.local.md" "$d/.claude/CLAUDE.md" 2>/dev/null || true; d="$(dirname "$d")"; done)
expect "no CLAUDE.md between the demo folder and ~ (the agent sees only its own instructions)" \
  "the agent would also load: $(words "$stray") (move the clone, or that file)" test -z "$stray"
expect "AGENTS.md and README.md in ${DEMO_LANG}" "AGENTS.md is not the ${DEMO_LANG} seed" cmp -s "${ROOT}/seed/${DEMO_LANG}/AGENTS.md" "${DEMO_DIR}/AGENTS.md"
agent_config_ok() {
  jq -e '.mcpServers | has("confluent") and has("cmf")' "${DEMO_DIR}/.mcp.json" \
  && jq -e '.permissions.deny | index("mcp__confluent__delete-topics")' "${DEMO_DIR}/.claude/settings.json" \
  && jq -e '.mcpServers | has("confluent") and has("cmf")' "${DEMO_DIR}/.bob/mcp.json" \
  && test -d "${DEMO_DIR}/.claude/skills/kafka-schema-registry" -a -d "${DEMO_DIR}/.bob/skills/kafka-schema-registry"
}
expect "agent configuration: MCP servers, permissions and skills (Claude Code and Bob)" "agent configuration incomplete" agent_config_ok
expect ".env has the fraud-app credentials" ".env is wrong" grep -qx "KAFKA_SASL_PASSWORD=${FRAUD_APP_PASSWORD}" "${DEMO_DIR}/.env"
expect ".kube/config reaches the cluster" ".kube/config does not reach the cluster" \
  kubectl --kubeconfig "${DEMO_DIR}/.kube/config" -n "$NAMESPACE" get pods
expect ".venv has confluent-kafka with Avro" ".venv is incomplete" "${DEMO_DIR}/.venv/bin/python" -c 'import confluent_kafka.schema_registry.avro, pytest'
# The folder brings its own skills and servers: global copies would clash with them.
clash=$(ls -d "${HOME}/.claude/skills/kafka-schema-registry" "${HOME}/.claude/skills/kafka-streams-programming" 2>/dev/null || true)
expect "no global Confluent skills in ~/.claude/skills" "global Confluent skills would clash with the folder's own: $(words "$clash")" test -z "$clash"
bob_mcp=$(jq -r '(.mcpServers // {}) | keys[]' "${HOME}/.bob/settings/mcp.json" 2>/dev/null | grep -x -E 'confluent|cmf' || true)
[[ -z "$bob_mcp" ]] || warn "IBM Bob: global MCP server(s) $(words "$bob_mcp") in ~/.bob/settings/mcp.json would clash with the folder's own"

finish_checks "Reset"
cat <<EOF

Ready. Open ${DEMO_DIR} as the root folder in VS Code, start a NEW Claude Code session, check /mcp
(confluent, cmf) and /skills, and paste request 1 ($( [[ "$DEMO_LANG" == es ]] && echo "docs/prompts.es.md" || echo "README.md" )).
EOF
