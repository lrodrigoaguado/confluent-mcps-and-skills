#!/usr/bin/env bash
# Request 5 (the live incident): writes ONE record that is not Avro (a JSON test message, as if someone
# had published by hand) into payments.v1. Every Flink job reading that topic fails with "Unknown magic
# byte!" and restarts in a loop (CMF shows the statements PENDING), so payments.fraud-flagged and
# payments.analytics stop. Run it from a terminal the audience doesn't see, once the two Flink jobs of
# request 3 are RUNNING; it shows their state 30 s later.
# reset.sh needs nothing extra afterwards: it deletes the topic and the statements.
#
# Usage: [DEMO_LANG=en|es] scripts/incident.sh [--help]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
[[ "${1:-}" =~ ^(-h|--help)$ ]] && { usage; exit 0; }
STATEMENTS="${CMF_URL}/api/v1/environments/${FLINK_ENV}/statements"

running=$(curl -sf "${STATEMENTS}?size=100" | jq '[.items[] | select(.status.phase == "RUNNING")] | length') \
  || die "CMF does not answer at ${CMF_URL}"
(( running > 0 )) || die "No RUNNING Flink statements: finish request 3 first."
if [[ "$DEMO_LANG" == es ]]; then note="prueba manual del equipo móvil"; else note="manual test from the mobile team"; fi
echo "{\"payment_id\":\"test-manual-0001\",\"amount\":\"15.500,00 €\",\"note\":\"${note}\"}" \
  | k -n "$NAMESPACE" exec -i kafka-0 -c kafka -- kafka-console-producer --bootstrap-server "$BOOTSTRAP_INTERNAL" \
      --topic payments.v1 >/dev/null 2>&1 \
  || die "Could not write to payments.v1 (does the topic exist?)"
echo "Injected one non-Avro record into payments.v1 (${running} statements were RUNNING). Their state in 30 s:"
sleep 30
curl -sf "${STATEMENTS}?size=100" | jq -r '.items[] | "  \(.metadata.name)  \(.status.phase)"'
