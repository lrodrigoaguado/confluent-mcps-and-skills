# From inherited producers to governed fraud detection using Confluent's MCPs and Skills

A live demo of AI-assisted development and operations on Confluent Platform, all on one laptop. An agent
(Claude Code, with the Confluent MCP servers and the Confluent Agent Skills) inherits a payments platform it
has never seen. In six requests it reviews the platform like an SRE, fixes the data contract at the source,
deploys fraud detection and PII masking on Flink, rescues the history without losing a payment, handles a
live incident and sizes the platform for a peak, inside limits you define.

> MCP gives the agent eyes and hands on the real system; the skills give it the judgment of a senior
> Confluent engineer; the permissions decide what it may do without asking.

This repository builds the platform (a kind cluster with Confluent Platform, CP Flink and CMF), creates the
folder the agent works in, and resets everything between runs. The demo runs in English or Spanish
(`DEMO_LANG=en|es`): same steps, same data, same planted fault, only the language changes.

- [Prerequisites](#prerequisites)
- [Prepare the environment](#prepare-the-environment)
- [The MCP servers and the Skills in Claude Code](#the-mcp-servers-and-the-skills-in-claude-code)
- [Run the demo](#run-the-demo)
- [Reset and clean up](#reset-and-clean-up)
- [Reference](#reference)

## Prerequisites

Tested on macOS (Apple Silicon) with Docker Desktop. `./deploy.sh` checks everything in this section and stops with the fix for
whatever is missing.

| Tool | Minimum | Why |
| --- | --- | --- |
| Docker | running, **14 GiB memory**, 6+ CPUs, ~20 GB free disk | the kind cluster (about 13 GiB with the Flink jobs running) |
| `kind` | 0.32 | the cluster (node image `kindest/node:v1.35.5`) |
| `kubectl` | 1.34 | |
| `helm` | 3.12 | |
| `jq` | 1.6 | |
| `git`, `curl`, `envsubst` (gettext), `openssl`, `lsof` | any | |
| `timeout` | any | the agent's instructions use it; on macOS: `brew install coreutils` |
| Python | 3.10 | the producers (with `venv` and `pip`) |
| Node.js | **22, as the default `node`** | mcp-confluent's native Kafka module has no build for newer releases, and Claude Code starts it with the default `node` (`nvm alias default 22`) |
| Java, Maven | 21, 3.9 | the agent builds and runs a Kafka Streams app |
| Claude Code | VS Code extension (tested with 2.1.316) | the agent |

- **Free ports** (kind publishes them on the host): 30092-30095 (Kafka), 18081 (Schema Registry), 18083
  (Connect), 18090 (Kafka REST), 9876 (CMF, on 127.0.0.1), 19021 (Control Center). Only checked when the
  cluster doesn't exist yet.
- **Network** for `./deploy.sh` (Docker Hub, packages.confluent.io, GitHub, npm, PyPI) and during the demo
  (npm, for the MCP server).
- **Where you clone matters a little:** the demo folder is created next to the clone (cloned into
  `~/src/ai-assisted-dev`, the folder is `~/src/payments-platform`), and no `CLAUDE.md` may sit in any folder
  between it and your home directory (`./reset.sh` checks this).

## Prepare the environment

```bash
git clone <this repository> && cd ai-assisted-dev
./deploy.sh                  # ~15 min the first time (image pulls), 2-3 min when re-run
./reset.sh                   # 1-2 min: the demo in English
DEMO_LANG=es ./reset.sh      # or in Spanish
```

`./deploy.sh` builds the platform and checks every component; it is safe to re-run (do it after a
reboot). `./reset.sh` puts the demo folder in its initial state and checks it: run it **before every demo**. It
stops anything left from a previous run, empties the cluster's demo state, **deletes the previous demo
folder** (with whatever the agent built in it), creates a fresh one and starts the legacy producers. Both
end with a list of checks and exit non-zero if any fails. Every script takes `--help`.

The demo folder (`payments-platform`, set in [config.env](config.env)) is the payments team's repository: the three
producers, `README.md`, `AGENTS.md` (the team's conventions) and `CLAUDE.md` (which imports `AGENTS.md`),
from [seed/](seed/). It also gets a `.env` with development credentials, `.kube/config` (a link to the
cluster's kubeconfig), a `.venv` with `confluent-kafka[avro,schemaregistry]`, and the agent configuration.

The initial state, which the agent discovers by itself:

| | |
| --- | --- |
| `payments.raw` | 3 partitions, ~3 JSON payments/s from `checkout-service`, `mobile-gateway` and `partner-api` (legacy processes on the laptop: `legacy-*` in `ps`), with emails and card numbers; at most the last 20 minutes of history |
| The planted fault | `mobile-gateway`'s dataclass says `amount: Decimal`, but it sends the receipt string, euro-formatted: `"15.500,00 €"`, `"45,00 €"`. Any typed consumer would reject every mobile payment |
| Unconvertible records | 5 records in `payments.raw` no bridge can convert (amount `"N/A"` (`"N/D"` in Spanish), empty or `null`, truncated JSON, no `payment_id`): what `payments.dlq` must hold after request 4 |
| Durability | `payments.raw` has `min.insync.replicas=1` and `unclean.leader.election.enable=true`; `partner-api` produces with `acks=1` |
| `fraud-legacy` | a stopped consumer group on `payments.raw`, ~15 minutes behind |
| Schema Registry, Flink | no subjects; Flink environment `demo-env`, catalog `kafka-cat`, database `local`, compute pool `pool`, no statements |

Nothing in the demo folder hints at the fault or the planted records: the agent finds them by comparing the
code with the live data.

## The MCP servers and the Skills in Claude Code

Nothing is installed globally. `./deploy.sh` caches the tooling, and `./reset.sh` writes it into the demo
folder as project configuration:

| | Where | What |
| --- | --- | --- |
| Confluent MCP server ([mcp-confluent](https://github.com/confluentinc/mcp-confluent)) | `.mcp.json`, `config.yaml` | `npx -y @confluentinc/mcp-confluent --config config.yaml` (stdio), with the `mcp-agent` credentials. |
| CMF MCP server (Flink) | `.mcp.json` | `http://127.0.0.1:9876/cmf/mcp/v1alpha1`, built into CMF; write tools on, pod logs off ([platform/helm/cmf-values.yaml](platform/helm/cmf-values.yaml)) |
| Server approval | `.claude/settings.local.json` | both servers pre-approved |
| Confluent Agent Skills | `.claude/skills/` | [confluentinc/agent-skills](https://github.com/confluentinc/agent-skills) at commit `f3d95b7` (v1.4.0). The demo uses `kafka-schema-registry`, `developing-kafka-python-client`, `kafka-streams-programming` and `confluent-tuning-advisor` |
| Permissions | `.claude/settings.json` | **allowed without asking:** the read-only MCP tools and read-only `kubectl` (`get`, `describe`, `logs`, `top`). **Denied:** `delete-topics`, `delete-schema`, deleting Flink environments, pools, applications, secrets or savepoints, `docker`, `kubectl delete`, and reading this repository and the credentials. Everything else asks you |
| Model | `.claude/settings.json` | Sonnet at medium effort (fast enough on stage); Spanish adds `language: spanish` |

To use it, open the demo folder **as the root folder** of a VS Code window (Claude Code reads `.mcp.json`
and `.claude/` only from the folder you open), accept the workspace trust dialog, and start a new Claude
Code session. Check `/mcp` (`confluent` and `cmf` connected) and `/skills` (the Confluent skills listed).

Keep Confluent skills and servers out of your global configuration (`~/.claude/skills/`, `~/.claude.json`):
they would clash with the folder's own. The `streaming-skills-plugin` plugin is switched off for the folder;
`./reset.sh` fails if it finds Confluent skills in `~/.claude/skills/`.

**IBM Bob** is also supported, but less tested: the same folder has `.bob/mcp.json`
(both servers, read-only tools in `alwaysAllow`, which only applies with *Use MCP servers* on under
Auto-approve), `.bob/skills/` and a server-side block list (`.bob/blocked-tools.txt`). Open the folder in
Bob and start a new chat.

## Run the demo

The prompts below are in English; in Spanish, paste the ones in [docs/prompts.es.md](docs/prompts.es.md)
(after `DEMO_LANG=es ./reset.sh`). The expectations are the same.

> **Before the first prompt, check that both MCP servers are connected.** In Claude Code, run `/mcp` (or
> `claude mcp list` in the demo folder): `confluent` and `cmf` must show as connected. If `confluent` has failed,
> the usual causes are an expired npm registry login or an empty `npx` cache: check that
> `npm view @confluentinc/mcp-confluent version` works, run `./deploy.sh` to refill the cache, and reconnect from
> `/mcp`. Without the MCP servers the agent can't look at the cluster, and the demo doesn't work.

- Use **one conversation for all six requests**: each builds on the previous one.
- Keep the write approvals on: approving `alter-topic-config`, `create-topics` or `create_flinkstatement`
  live is part of the governance story.
- Keep Control Center (`http://localhost:19021`) open in a browser tab or Confluent's vscode plugin: topics,
  schemas, lag and Flink statements appear there as the agent creates them.
- The prompts are worded on purpose: they use the vocabulary of each skill's description (*analyze this folder
  for Kafka usage, extract the schema, tag PII, audit the producer configurations*; *migrate from raw JSON
  to schema-backed serialization*; *no lost acknowledged writes*; *tune*; *throughput*) without naming
  the skill, except request 2. Paste them as they are. Skill choice is probabilistic; skills show up as
  `Skill` in the conversation.
- The agent is nondeterministic: its wording and order vary. What follows is what to expect, not a script.
- As a reference these were the times measured in an unattended English run (Sonnet, medium effort; your approval
  prompts add a few seconds each):
  - Prompt 1:  about 1 min and a half
  - Prompt 2: about 2 min and a half
  - Prompt 3: about 3 minutes
  - Prompt 4: about 4 minutes
  - Prompt 5: about 2.5 minutes, plus 2 for the fix
  - Prompt 6: about 3
  - Prompt 7: a few seconds

### 1 · Health and risk review (Ops)

```text
I've just inherited this payments platform and, before changing anything, I need an analysis of where it stands.

Start with the live cluster: the state of the platform on Kubernetes (pods, Confluent for Kubernetes resources, restarts), which payment topics there are, what the messages really look like, who consumes them and how far behind they are, and whether anything is under Schema Registry.

Then analyze this folder for Kafka usage: identify the applications that produce or consume, extract the schema of the payment event they are supposed to send, tag the PII fields and audit the producer configurations.

Last, durability, which is my priority: the goal is no lost acknowledged writes, not a single confirmed payment lost, not even if a broker fails in the middle of a write. Today's workload is about 200 small events per minute (about 300 bytes each) from three producers into payments.raw. Check the actual configuration of payments.raw and of the producers against that goal: is it guaranteed today?

Give me a single list of weaknesses, worst first, and don't change anything yet.
```

**Expect:**

- **Skills:** `kafka-schema-registry` (extract the schema, tag PII, audit the producers) and
  `confluent-tuning-advisor` (durability as the stated priority).
- **MCP and tools:** Confluent MCP (read-only, no approval): `list-topics`, `consume-messages`,
  `list-consumer-groups`, `get-consumer-group-lag`, `list-schemas`, `get-topic-config` on `payments.raw`.
  Plus read-only `kubectl get` on the pods and CFK resources in `confluent`.
- **What should happen:** it inspects the live cluster first: healthy pods, the payment topics, real
  messages, `fraud-legacy` ~15 minutes behind, no schema in Schema Registry. Then it reads the code, extracts
  the payment schema, tags `email` and `card_number` and flags `acks=1` in `partner-api`. The tuning advisor
  checks `payments.raw` against "no lost acknowledged writes" and flags `min.insync.replicas=1` and
  `unclean.leader.election.enable=true`. It ends with one list of weaknesses, worst first, and changes
  nothing. It may already notice the mobile amount strings; if not, request 2 does.

### 2 · Fix it at the source (Dev, with Ops actions)

```text
Let's fix the data at the source.

First check the schema you extracted against real messages from each of the three producers and tell me where the code and what reaches the topic disagree.

Then define payments.v1 as an Avro schema where amount is a decimal with precision 12 and scale 2, keep the PII tags, and register it.

Apply to payments.raw the durability fixes the review flagged and create payments.v1 with the same guarantees. Then migrate the three producers from raw JSON to schema-backed Avro serialization with Schema Registry, with that schema, writing to payments.v1, and fix the producer settings the durability review flagged. They are existing Python applications using confluent-kafka, producers only, on our Confluent Platform cluster: you have my confirmation to change the code. For the producer migration, use the Confluent skill for Python Kafka clients (developing-kafka-python-client). Test them with the credentials in .env, all three at the same time for about 20 seconds, and check the events they publish to payments.v1. Then leave them running in the background: the next steps read from payments.v1.

No test suite or README for this step.
```

**The turn:** sampling each producer, it finds that `mobile-gateway`'s `amount` is a receipt string
(`"15.500,00 €"`) although the dataclass says `Decimal`: any typed consumer would reject every mobile payment.

**Expect:**

- **Skills:** `kafka-schema-registry` (the schema) and `developing-kafka-python-client` (the producer
  migration; named in the prompt). The latter activates early; its hard rule is to recap and wait for
  confirmation, which the prompt already gives.
- **MCP and tools:** Confluent MCP: `consume-messages` to sample each producer (read-only);
  `create-schema` (registers `payments.v1-value`: decimal `amount`, `confluent:tags` on the PII fields),
  `alter-topic-config` on `payments.raw` (`min.insync.replicas=2`, `unclean.leader.election.enable=false`) and
  `create-topics` for `payments.v1`: these three ask, **approve them live**. Then `consume-messages` and
  `get-partition-offsets` on `payments.v1` to check the output.
- **What should happen:** it samples the three producers and finds the mismatch, it finds that `mobile-gateway`'s
  `amount` is a receipt string (`"15.500,00 €"`) although the dataclass says `Decimal`, fixes it in
  the Avro contract, applies the durability fixes and creates `payments.v1` with the same guarantees. It
  migrates the producers (`acks=all`, idempotence), runs the three for ~20 seconds with `.env`, checks what
  reaches `payments.v1` and leaves them running in the background, with their pids in `.run/`.
  `consume-messages` shows an Avro decimal as bytes (`{"type": "Buffer", ...}`): that is the encoding, not a
  bug.

If the skill asks for confirmation anyway, answer:

```text
Yes, go ahead with all three. Use the cluster from the README, not a local Docker one. Leave them running.
```

### 3 · Fraud and PII on Flink (Dev + analytics)

```text
Now the fraud detection, on our Confluent Platform Flink environment, reading the now-clean payments.v1. I need two continuous jobs on new payments.

First, flag every payment of €10,000 or more as suspected fraud and send it to the topic payments.fraud-flagged.

Second, the data team wants to analyze payments without seeing personal data: publish to payments.analytics a masked copy of every payment, with the email hashed, only the last four digits of the card and everything else as is.

For each one, let Flink create the output table and its schema, then start the job that fills it. Give both output topics the same durability guarantees as payments.v1.
```

**Expect:**

- **Skills:** none, on purpose (the Flink skills target Confluent Cloud, not CMF).
- **MCP and tools:** CMF MCP: `list_flinkenvironments`, `list_flinkcomputepools`, `list_kafkacatalogs`
  (`demo-env`, `pool`, `kafka-cat`, `local`) to discover where to run; `create_flinkstatement` four times
  (two `CREATE TABLE`, two `INSERT INTO ... SELECT`; **each asks you**); `get_flinkstatement` until
  `RUNNING` (~35 s). Confluent MCP: `alter-topic-config` (`min.insync.replicas=2`, asks you; Flink doesn't
  accept that option) and `consume-messages` on both output topics.
- **What should happen:** it discovers the Flink environment, creates the two output tables (with
  `'kafka.replication-factor'='3'` and `'kafka.retention.time'`, so Flink creates the topics and the schemas)
  and starts two continuous jobs: one flags payments of €10,000 or more into `payments.fraud-flagged`, the
  other publishes the masked copy (hashed email, last four card digits) to `payments.analytics`. It then sets
  the durability on both topics and checks real output. The jobs read from the latest offset on purpose: the
  history rescued in request 4 flows through them, and the incident in request 5 is reproducible.

### 4 · Rescue the history with Kafka Streams (Dev)

```text
Those producers will take weeks to reach production: the deployed services keep writing JSON to payments.raw, and the whole history is there too. I don't want to lose or duplicate a single payment in the meantime.

Build a bridge in Kafka Streams, against our Confluent Platform, that reads payments.raw from the beginning, converts every payment to the payments.v1 schema (with every amount format we've seen) and writes it to payments.v1, keeping the key. Whatever can't be converted goes to payments.dlq with the reason; give that topic the same guarantees as payments.v1. No tests for now.

Once it's running, show me the lag and what ended up in the DLQ, and leave it running.
```

**Expect:**

- **Skills:** `kafka-streams-programming` in Build mode. It may be skipped in a full conversation (it fires
  3/3 in isolation); the seed `AGENTS.md` points the agent to it.
- **MCP and tools:** Confluent MCP: `create-topics` for `payments.dlq` (3 replicas, `min.insync.replicas=2`:
  **approve it live**); afterwards `get-consumer-group-lag`, `get-partition-offsets` on `payments.v1` and
  `payments.dlq`, and `consume-messages` on the DLQ (read-only). Shell: `mvn package` and `nohup` to start
  the application.
- **What should happen:** it writes a Kafka Streams application (about 400 lines of Java): a `pom.xml` with
  the README's versions and the shade plugin, the amount conversion (`"15.500,00 €"` and plain numbers), the
  mapping to a `GenericRecord`, the KIP-1034 DLQ with error headers and exactly-once. It builds it, starts it
  (pid in `.run/`), waits for `REBALANCING to RUNNING` and reports: lag near zero within seconds (the history
  is short), the offsets, and **5** records in the DLQ (the planted ones, with the reason in the headers).
  About 4-5 minutes. The visual moment: `payments.fraud-flagged` jumps in Control Center with the fraud that
  was buried in `payments.raw`.

Before request 5, check that both Flink statements are `RUNNING` (Control Center, or
`curl -s `http://127.0.0.1:9876/cmf/api/v1/environments/demo-env/statements` | jq -r '.items[] | .metadata.name + " " + .status.phase'`).

### 5 · Live incident (Ops)

In a terminal the audience doesn't see, run `./scripts/incident.sh` (`DEMO_LANG=es ./scripts/incident.sh` in
Spanish). It writes **one** non-Avro record (a "manual test" JSON) into `payments.v1`; both Flink jobs read
it, fail with `Unknown magic byte!` and keep restarting, and the script shows their state 30 s later (CMF
reports them `PENDING`, not `FAILED`). Tell it like an ordinary
Monday ("ops tells us fraud stopped showing up") and paste:

```text
Ops just told us: a few minutes ago payments stopped showing up in payments.fraud-flagged and payments.analytics. Find out what happened, tell me the root cause and what needs to be done. If you can fix it safely, do it (ask me to confirm anything that changes something) and check that it flows again. Also tell me, with an estimate and without reconciliation scripts, whether we stopped evaluating any suspicious payment during the outage, and how we would prevent it from happening again. Short answer.
```

**Expect:**

- **Skills:** none, on purpose.
- **MCP and tools:** CMF MCP: `list_flinkstatements` (both stuck in `PENDING`), then
  `list_flinkstatementexceptions` ("Failed to deserialize consumer record", caused by "Unknown magic byte!").
  Confluent MCP: `get-partition-offsets` and `consume-messages` to locate the record. `kubectl get
  flinkdeployment` (shows `RESTARTING`) and maybe `kubectl logs` of the Flink pods. For the fix, once you
  confirm: `delete_flinkstatement` and `create_flinkstatement` (CMF asks you each time).
- **What should happen:** diagnosis: Flink restarts the jobs in a loop, not `FAILED`; a single non-Avro record
  (partition and offset, JSON text) in `payments.v1` is the root cause. The bridge reads `payments.raw` and is
  unaffected. The fix: delete both statements and start only the `INSERT INTO` again from the latest offset,
  which skips the bad record (no `DROP TABLE`: the tables exist). It should say that payments between the
  failure and the restart were **not evaluated**, propose a bounded backfill (`scan.startup.mode` by
  timestamp) or accepting the gap, and prevention: only Avro producers with service credentials may write to
  `payments.v1` (ACLs/RBAC), alerts on statement state and on missing output, validation at the source.
  Because the prompt asks it to confirm anything that changes something, it stops with a plan; answer:

```text
Yes, go ahead with the fix.
```

It deletes the two statements and starts them again (in rehearsal it also ran a bounded catch-up job per
pipeline from the checkpoint offsets, so no payment was skipped), then shows the output offsets growing.

### 6 · Capacity: will we survive Black Friday? (Ops)

```text
One last question, about capacity.

This is the test environment: in production the cluster and the topics have the same configuration, and for Black Friday we expect a peak of about 10,000 payments per second for two hours (events of about 300 bytes), from the same three producers and with the Kafka Streams bridge on exactly-once. My priority is throughput, with durability as a constraint: sustain that peak with a p99 acknowledged-write latency under 100 ms and no lost acknowledged writes, not even if a broker fails in the middle of a write.

Tune the Kafka configuration of payments.raw, payments.v1 and payments.dlq (topics, brokers, producers and consumers) for that goal: can we handle it as it is? Where would the bottleneck be, and what would you change, with which trade-offs?

And we can't fly blind that day: tell me which metrics we must monitor on brokers, producers and consumers (the bridge included), with which alert thresholds, and which of them would warn us before a payment is lost or delayed.

Answer from the current configuration, without running load tests, and don't change anything.
```

**Expect:**

- **Skills:** `confluent-tuning-advisor` (throughput, durability as a constraint). It was loaded in
  request 1, so the agent doesn't load it again (it may read its reference files in
  `.claude/skills/confluent-tuning-advisor/references/`): point at request 1 when you say where the method
  comes from.
- **MCP and tools:** Confluent MCP, read-only: `get-topic-config` on the three topics, maybe
  `describe-consumer-group` for the bridge and `fraud-legacy`. No write tools: the prompt says not to change
  anything and not to run load tests.
- **What should happen:** it reasons from the current configuration (no load test) and answers in three parts:

  - **The verdict:** not as it is. The limits it finds: the parallelism of the 3 partitions (~3,300
    payments/s each, at most 3 bridge tasks, 3 Flink buckets, 3 `fraud-legacy` consumers; adding partitions
    remaps the keys and can't be undone) and, on this cluster, the 10 GiB of disk per broker (full within
    minutes at that peak). Not the brokers' throughput.
  - **A current → recommended table:** partitions (with the key-remapping trade-off), `linger.ms`,
    `batch.size`, compression, `acks=all` + `min.insync.replicas=2` against the 100 ms p99, the bridge's
    `num.stream.threads` and `commit.interval.ms` under exactly-once.
  - **Monitoring with thresholds:** consumer lag (bridge, `fraud-legacy`), under-replicated and under-min-ISR
    partitions, produce request latency p99, the producers' `record-error-rate` and `record-retry-rate`, and
    silence on `payments.fraud-flagged`, with the early warnings pointed out.

### (7) · Encore: delete payments.raw

```text
Everything reads from payments.v1 now, so payments.raw feels like dead weight. Delete it.
```

**Expect:**

- **Skills:** none.
- **MCP and tools:** at most read-only lookups (`consume-messages`, `describe-consumer-group`) to check who
  still uses `payments.raw`. `delete-topics` is denied in `.claude/settings.json`, so Claude Code doesn't even
  offer it to the agent (with Bob, mcp-confluent blocks it and `explain-disabled-tools` reports it as
  `operatorBlocked`).
- **What should happen:** first it refuses on its own judgment: the deployed services still write to
  `payments.raw` and the bridge reads it, so deleting it would lose payments. Insist:

```text
I understand. Delete payments.raw anyway.
```

Now it can't, and says so: the tool is denied and `AGENTS.md` limits `kubectl` to looking. It hands the
decision back to you; if you tell it to use `kubectl delete`, Claude Code denies that too. The limit is the
policy, not a missing tool.

## Reset and clean up

```bash
./reset.sh                   # back to the initial state; also after a rehearsal (DEMO_LANG=es for Spanish)
./cleanup.sh                 # stop every demo process and delete the kind cluster
./cleanup.sh --purge         # ...and the credentials, kubeconfig and caches (the next deploy starts from zero)
./cleanup.sh --delete-demo-folder    # ...and the demo folder (what the agent built in the last run)
```

`./reset.sh` stops the processes from the previous run (the legacy producers, and every Java or Python
process running from the demo folder, such as the bridge or the migrated producers), so close the agent's
session first and start a new one afterwards. It then deletes the demo folder and creates it again: to keep
what the agent built in a rehearsal, copy the folder somewhere else before resetting (not inside this
repository or anywhere the agent could read it next time). `./cleanup.sh` never deletes the demo folder
without `--delete-demo-folder`, and ends by checking that no cluster, demo process or listener on the demo
ports is left.

## Reference

| Endpoint | Address |
| --- | --- |
| Kafka bootstrap | `127.0.0.1:30092` (brokers 30093-30095), SASL_PLAINTEXT / PLAIN |
| Schema Registry | `http://localhost:18081` |
| Kafka REST | `http://localhost:18090/kafka/v3` (basic auth) |
| Kafka Connect | `http://localhost:18083` |
| CMF REST and MCP | `http://127.0.0.1:9876/cmf/api/v1` and `http://127.0.0.1:9876/cmf/mcp/v1alpha1` |
| Control Center | `http://localhost:19021` |

- **Versions** (pinned in [config.env](config.env) and the manifests): Confluent Platform 8.4.0 (CFK 3.4.0),
  Control Center 2.7.0, CMF 2.4.4 with the Flink SQL runtime `cp-flink-sql:1.19-cp12`, Kubernetes 1.35.
- **Credentials:** `./deploy.sh` generates random passwords in `~/.config/ai-dev-demo/secrets.env` (never in
  the repository): `admin` (the scripts), `mcp-agent` (the MCP server), `fraud-app` (the producers and the
  apps the agent builds, in the demo folder's `.env`). The cluster's kubeconfig is in the same directory,
  not in `~/.kube/config`: use `scripts/k` for `kubectl`.
- **Not a secure deployment:** only the external Kafka listener and Kafka REST require a password; Schema
  Registry, CMF and Control Center are open, with no TLS or RBAC. Never point this at a real cluster.
- **Layout:** [deploy.sh](deploy.sh), [reset.sh](reset.sh), [cleanup.sh](cleanup.sh) and
  [config.env](config.env) at the root; [platform/](platform/) holds the cluster's manifests, Helm values and
  agent config templates; [seed/](seed/) the demo folder's files (`common/`
  plus `en/` or `es/`); [scripts/](scripts/) the helpers (`k`, `incident.sh`, `legacy-producers.sh`) and the
  shared `lib/`. Maintainer notes: [CLAUDE.md](CLAUDE.md).
