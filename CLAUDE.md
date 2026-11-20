# CLAUDE.md: maintainer notes

The README is for presenters; this file is for whoever changes the repository. The demo must work every time:
keep the infrastructure simple, and change the story only on purpose.

## What this is

A live demo: an agent (Claude Code; IBM Bob as a secondary, unrehearsed option) with mcp-confluent, the CMF MCP
server and the Confluent Agent Skills turns an inherited payments platform into governed fraud detection, in six
requests (README "Run the demo"; Spanish prompts in `docs/prompts.es.md`). A local Confluent Platform + CP Flink
cluster on kind is the platform. Not for production. No tests or linters: `./deploy.sh` and `./reset.sh` end with
their own checks, and `shellcheck -x -P SCRIPTDIR` must stay clean on every script.

```bash
./deploy.sh        # platform + tooling cache + checks; idempotent
./reset.sh         # initial state + demo folder + checks; DEMO_LANG=en|es
./cleanup.sh       # [--purge] [--delete-demo-folder]
scripts/k ...      # kubectl for the demo cluster (kubeconfig in SECRETS_DIR, never ~/.kube/config)
scripts/incident.sh            # request 5
scripts/legacy-producers.sh start|stop|status
```

## Layout and contracts

- `config.env` is the only configuration: `DEMO_LANG`, `DEMO_FOLDER_NAME` (`payments-platform`), `SECRETS_DIR`,
  pinned versions. `scripts/lib/common.sh` derives paths and endpoints from it; every script sources it.
- **Image tags are hardcoded separately** in `platform/cp/platform.yaml`, `platform/flink/flink.yaml` and
  `platform/k8s/flink-image-prepull.yaml`: bump them together with the chart versions in `config.env`.
- **The demo folder** is `$(dirname repo)/$DEMO_FOLDER_NAME`, next to the clone, never inside it: Claude Code
  loads the `CLAUDE.md` of every parent folder, and this file names the planted fault, the planted records and the
  incident. A demo folder inside the repo made the agent skip the discovery the demo is about. `reset.sh` fails if
  any `CLAUDE.md` sits between the folder and `~`. The generated `.claude/settings.json` also denies the Read tool on
  this repo and on `SECRETS_DIR`; a Bash `cat` is not covered.
- **The seed is the source of truth** for the pristine folder: `seed/common/` (producers, `.gitignore`, `CLAUDE.md`
  = `@AGENTS.md`) + `seed/<lang>/` (`AGENTS.md`, `README.md`). `en` and `es` must stay translations of each other:
  same rules, same versions. The legacy producers run the same code from `seed/common/producers/`, so what the
  agent reads is what produces the data. Never use a previous run's folder as a template.
- **Reset contract** (`reset.sh`, in order): (1) stop the legacy producers (by process name `legacy-*`) and every
  `java`/`python` process whose cwd or command line is in the demo folder (no pid file needed;
  never `claude`, `node`, shells); (2) delete Flink statements (CFK and CMF), `KafkaTopic` resources and topics
  except `payments-raw`/`payments.raw` and internal ones, CFK `Schema` resources **before** subjects (CFK would
  re-register them) and then their ConfigMaps (CFK keeps those until the `Schema` is gone), non-internal consumer
  groups except `fraud-legacy`; re-plant `min.insync.replicas=1` and `unclean.leader.election.enable=true` on
  `payments.raw`; trim its history to the last 20 minutes and never older than the previous planting
  (`.run/last-plant-epoch`), so the 5 planted records are never doubled; plant them; rewind `fraud-legacy` 15
  minutes; (3) delete the demo folder (no archive of previous runs is kept) and recreate it from the seed;
  (4) start the producers and check. Anything new the demo creates must be covered by the reset and its checks.
  The checks' own console consumers leave `console-consumer-*` groups: the reset deletes them, or the agent would
  list them in request 1.
- **The planted fault** is in `seed/common/producers/mobile-gateway/app.py`: the dataclass says `amount: Decimal`,
  the wire carries `display_amount()`, e.g. `"15.500,00 €"`, in both languages. Every mobile payment has the comma
  decimal and the symbol, so a typed parser rejects all of them. No hints about it, the planted records or the
  incident may go into `seed/`.
- **Durability review:** the two settings above on `payments.raw` (`platform/k8s/payments-raw.yaml`, re-planted by
  the reset) and `acks=1` in `partner-api`; only the last one is visible from code.
- **Language:** `DEMO_LANG` changes the seed, Claude Code's `language: spanish`, the planted `"N/A"`/`"N/D"`
  amount and the incident record's note. Nothing else: same data, steps and checks. Script output is English.
- **No application runs in the cluster** (deliberate: it is the Kafka and Flink platform). The legacy producers
  and whatever the agent builds run on the laptop with the `fraud-app` credentials against `127.0.0.1:30092`.
  `AGENTS.md` tells the agent never to stop the legacy ones and to write pid files in `.run/`.
- `deploy.sh` order matters: kind -> cert-manager -> CFK (`enableFlinkSQL=true`) -> Flink operator -> CMF
  (`platform/helm/cmf-values.yaml`, MCP server on, kept out of the applied directories) -> `platform/cp/` -> CRs
  RUNNING -> `platform/flink/` (Flink CRs report `status.cmfSync.status=Created`) -> `platform/k8s/` -> tooling
  cache. `kubectl apply -f <dir>` is not recursive.
- Never run two `deploy.sh` (or a deploy and a cleanup) at once. The machine may run unrelated kind clusters and
  Kafka containers: touch only what is named `ai-dev`.

## Constraints found the hard way

- **Memory:** ~13 GiB with the Flink jobs running; short of it, the kind control plane starves (API timeouts,
  controller-manager crash loops, Services without endpoints). `deploy.sh` requires 14 GiB.
- **Ports:** kind `extraPortMappings` to NodePorts, so no port-forwards; mappings can't be added to an existing
  cluster (recreate it). Brokers advertise `127.0.0.1:3009x`, not `localhost` (kind publishes IPv4 only; clients
  try `::1` first and log refused connections). From inside a container only the bootstrap connection works.
- **CFK:** every CP component that talks to Kafka needs `dependencies.kafka.bootstrapEndpoint` on the internal
  listener (`kafka.confluent.svc.cluster.local:9071`); auto-discovery picks the SASL/PLAIN external listener and
  fails ("no secretRef specified in service discovery for auth type plain"). Changing a listener on a running
  cluster updates the ConfigMap but doesn't roll the brokers: `scripts/k -n confluent rollout restart
  statefulset/kafka`. Control Center needs Prometheus/Alertmanager plus the `_c3` telemetry `configOverrides` on
  both KRaftController and Kafka. `clusterID` is pinned on the KRaftController (`CLUSTER_ID` in common.sh, the
  mcp-confluent template). Topics go through the authenticated `KafkaRestClass` `default`.
- **CFK Flink SQL (preview CRDs):** the database needs `ddlEnvironments` or `CREATE TABLE` fails; catalog
  `kafkaClusters` is rejected (use `FlinkKafkaDatabase`).
- **CMF SQL:** statements need the `cp-flink-sql` image (Flink 1.19 only; plain `cp-flink` misses
  `ce-flink-sql-job.jar`); `INSERT INTO` requires `execution.checkpointing.interval` on the pool; CTAS is
  unsupported on the Kafka catalog; `CREATE TABLE` uses `DISTRIBUTED INTO n BUCKETS` and accepts only
  `kafka.replication-factor` and `kafka.retention.time` as topic options (set `min.insync.replicas` afterwards);
  `'error-handling.mode'` is accepted but does not skip bad records, so one non-Avro record fails a job forever
  ("Unknown magic byte!"): the request 3 jobs read from the latest offset, which also makes request 5 reproducible.
  A `'€'` literal in Flink SQL never matches the data (on the wire the producers' `json.dumps` escapes it as
  `\u20ac`): detect the amount format by its shape. Computed columns,
  `WATERMARK` clauses and `ALTER TABLE` don't work; a CTE is passed to `TABLE ...` by name.
- **Kafka Streams** doesn't leave its group on shutdown (the broker drops it after the 45 s session timeout), and
  `kafka-consumer-groups --delete` exits 0 even when it fails: the reset retries and checks for "was successful".
- **No Terraform:** Confluent's provider targets Confluent Cloud; on this platform "schemas as code" would be a CFK
  `Schema` plus its ConfigMap. The demo registers schemas through the MCP `create-schema` tool, and the reset
  deletes any `Schema` resources.
- **mcp-confluent:** `produce-message` can't encode Avro decimals from JSON; `consume-messages` shows them as a
  Buffer and creates `mcp-confluent-<uuid>` groups (the reset deletes them). The config needs
  `extra_properties.security.protocol: SASL_PLAINTEXT` (default SASL_SSL), and `rest_endpoint` + `cluster_id` for
  `get-/alter-topic-config`. Its `--list-tools` output is coloured: strip ANSI codes before matching names (a
  `grep -w` on the raw output made the block check pass vacuously). Its native Kafka module has no Node 26 build,
  and an npx cache entry installed under a newer Node stays broken (`prepare_agent_tooling` removes it).
- **Confluent's managed Claude Code policy** (`allowManagedMcpServersOnly`) allows mcp-confluent only as the exact
  command `npx -y @confluentinc/mcp-confluent --config config.yaml` and the CMF server at the local URL
  `http://127.0.0.1:9876` (hence that kind mapping). So: Node 22 as the default `node`, no version pin, no
  `--block-tools-file` for Claude Code (the block list is `permissions.deny`). Don't work around the policy.
  `claude mcp list` / `/mcp` is the check.
- **CMF MCP write tools are all-or-nothing:** the destructive ones are in `permissions.deny` for Claude Code; Bob
  has no deny list, so they are simply not in its `alwaysAllow`.
- **Access model:** passwords are generated into `SECRETS_DIR/secrets.env` by `deploy.sh` and rendered into
  `platform/cp/credentials.yaml.tmpl` and `platform/agent/mcp-confluent.yaml.tmpl` (`render_secrets`); never in the
  repo (`deploy.sh` checks). `admin` for scripts, `mcp-agent` for MCP, `fraud-app` for apps. Known gaps: Schema
  Registry, CMF and Control Center are unauthenticated; with `kubectl` the agent could delete the `KafkaTopic`
  `payments-raw` (denied for Claude Code: `kubectl delete`); Docker access would let a shell reach the kind node.

## Prompts and skill activation

The model picks skills from the prompt wording, probabilistically. The prompts use each skill's description
vocabulary without naming it, except request 2. Test a wording change in a full conversation on a freshly reset
demo folder, never with this file in the agent's context (it names the planted fault and the incident, and would
skew the result). The demo folder lives next to the clone for that reason.

- **Request 1:** "analyze this folder for Kafka usage: identify the applications…" is the `kafka-schema-registry`
  description; durability as the stated **priority**, with a quantified goal and a workload, is what
  `confluent-tuning-advisor` asks for. "Analyze the producers of this repo" is too vague to activate it.
- **Request 2:** without naming the skill, `developing-kafka-python-client` does not fire reliably, so the prompt
  names it in parentheses. "You have my confirmation to change the code" plus the facts the skill asks for
  (existing app, producers only, Confluent Platform) answer its confirm-first rule.
- **Request 4:** the technical choices live in the seed, not in the prompt (`AGENTS.md` "Java services": shade
  jar, slf4j-simple, no Dockerfile/manifests/health checks, `GenericRecord` against the registered schema;
  README: KIP-1034 DLQ config, which the agent otherwise probes with javap). A short prompt is faster than a long
  one. The floor is about 400 lines of Java, a Maven build and the start-up.
- **Request 6:** ask for an absolute peak (10,000 payments/s), not "10x today" (~3 events/s, trivial: the answer
  is "plenty of headroom"); at that peak the 3 partitions are the limit. "This is the test environment" stops it
  extrapolating from laptop metrics. Answer the skill's intake questions in the prompt (one priority, a
  quantified target, the load shape, Flink excluded); two priorities and "Flink parallelism" made it not fire.
- **Requests 3 and 5** have no skill on purpose (the Flink skills target Confluent Cloud). The Java client skill
  has no Confluent Platform profile.
- **Skills in a full conversation:** `kafka-streams-programming` can be skipped in request 4 even though it fires
  in isolation. The seed `AGENTS.md` lists which skill goes with which work (Kafka Streams, Python clients,
  schemas, tuning); keep that list. A skill loaded earlier in the conversation is not loaded again: request 6
  uses the tuning advisor loaded in request 1.
- **The English prompts** are translations that keep the same vocabulary ("analyze this folder for Kafka usage",
  "migrate from raw JSON to schema-backed serialization", "no lost acknowledged writes", "tune"); keep both
  languages aligned.

## What the seed `AGENTS.md` is for

It is the team's conventions, and it shapes how fast and how governed the demo runs:
- Changes to the cluster go through the Confluent MCP tools (`create-topics`, `alter-topic-config`,
  `create-schema`, the CMF tools) and `kubectl` is only for looking. Telling the agent to keep cluster changes
  as manifests made it apply `KafkaTopic` manifests with `kubectl`, and the MCP approvals (the governance moment
  in requests 2 and 4) never happened.
- An explicit answer budget (20 lines, 40 for reviews or sizing) keeps the answers readable on a shared screen.
- "Don't read `.env`, `.mcp.json`, `config.yaml`": reading them in a compound command triggers an approval prompt.
- The "Checking your work" section (a live topic never goes quiet, fixed record counts, `timeout 30`, no
  reconciliation scripts, start independent things together, short answers) and the Flink section keep Sonnet at
  medium effort (the generated settings) fast, together with prompts that name the proof they want.

Behaviour the demo relies on: request 4 asks nothing, writes no tests and leaves exactly 5 records in the DLQ;
request 5 restarts only the `INSERT`s (no `DROP TABLE`), with bounded catch-up jobs so nothing is skipped. After
`incident.sh` a Flink statement goes from `RUNNING` to `PENDING` within 30 s and stays there (the FlinkDeployment
is `RESTARTING`, never `FAILED`); the CMF exceptions list (`.data[]`) shows "Failed to deserialize consumer
record" caused by "Unknown magic byte!". CFK does not revert the `min.insync.replicas` fix on `payments.raw`
(whose `KafkaTopic` spec still says 1) within 20 minutes; the agent flags the drift risk itself.
