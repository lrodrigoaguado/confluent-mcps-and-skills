# payments-platform: team conventions

- Java 21 and Maven for new services (client versions in the README); the producers are Python.
- Services read their Kafka connection from environment variables, never from code:
  `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`
  (protocol `SASL_PLAINTEXT`, mechanism `PLAIN`) and `SCHEMA_REGISTRY_URL`.
  In production the pipeline injects them. Locally, `.env` holds development credentials for the
  local cluster: load it, never commit it and never print the secrets. You don't need to read it, nor
  `.mcp.json` or `config.yaml`: the connection details are here and in the README.
- The platform runs on a local Kubernetes cluster that hosts only Confluent Platform and Flink.
  `kubectl` already points at it (`KUBECONFIG` is set; context `kind-ai-dev`). Everything is in the
  `confluent` namespace, managed by Confluent for Kubernetes (CFK). Change topics, topic configs,
  schemas and Flink statements with the Confluent MCP tools (`create-topics`, `alter-topic-config`,
  `create-schema`, the CMF tools): they ask us for approval and leave an audit trail. Use `kubectl`
  only to look (pods, logs, events, CFK resources), not to apply or delete anything. Ask before
  deleting anything. Don't run `docker`.
- No application runs in the cluster. Our services run on this laptop: they are built from this repo
  and started in the background with the `.env` credentials. So they can be stopped later:
  `nohup <command> > .run/<name>.log 2>&1 & echo $! > .run/<name>.pid` (create `.run/`).
  Stop one-off test runs when you are done; a service the next steps need is left running (and you
  say so).
- The three legacy services (`legacy-checkout-service`, `legacy-mobile-gateway`,
  `legacy-partner-api` in `ps`) are the real production traffic into `payments.raw`, operated by the
  platform team: never stop, restart or kill them. Our changes only reach them through a deployment
  that takes weeks.
- Python: `.venv/` (gitignored) already has `confluent-kafka[avro,schemaregistry]`; use
  `.venv/bin/python` instead of creating another environment.
- We follow the Confluent Agent Skills in `.claude/skills/`: load the one that matches the work before
  starting it (Kafka Streams apps: `kafka-streams-programming`; Python clients:
  `developing-kafka-python-client`; schemas and PII tagging: `kafka-schema-registry`; tuning and
  sizing: `confluent-tuning-advisor`). A skill already loaded in this conversation needn't be loaded again.

## Java services

- Maven, a single executable jar (`maven-shade-plugin`) and `slf4j-simple` for logging; configuration
  from environment variables. They are not deployed to the cluster from here, so no Dockerfile,
  Kubernetes manifests, health checks or Logback: the platform team adds those.
- Avro against the schema already registered: `auto.register.schemas=false` and `use.latest.version=true`.
  A service that only transforms uses `GenericRecord` with that schema, without generating classes.
- Kafka Streams: the dead letter queue is the native one (KIP-1034, see the README); exactly-once when a
  payment must not be lost or duplicated.

## Checking your work

- `payments.raw` is written to non-stop, so a topic never goes quiet: `poll()` always returns
  something. A script that reads a topic reads a fixed number of records, or stops as soon as every
  partition reaches the end offsets taken when it started.
- Every ad-hoc check runs under `timeout 30`. If it needs longer, it is the wrong check.
- Prove that something works with the Confluent tools: group lag, partition offsets and a few decoded
  records. No reconciliation scripts over whole topics and no measurement probes unless asked; reason
  from the current configuration and metrics.
- Only the tests the change needs: a few cases, not an exhaustive suite. Don't write READMEs or
  documentation unless asked; the summary in your answer is enough.
- Start independent things together (services, Flink jobs) and check them together afterwards.
- Answers are read on a shared screen: the result first, then what we need to know. At most about 20
  lines (40 for a review or a sizing): one table when there is a list, short bullets, no repeated
  detail. Offer more depth instead of writing it.
- In an incident: current state, root cause, the minimal safe fix, what was lost (if anything) and how
  to prevent it. Diagnose with the read tools before changing anything.
- To find a corrupt or non-Avro record in a topic: mcp-confluent `consume-messages` with
  `valueFormat.disableSchemaRegistry` from a timestamp (the one of "Restoring…" in the Flink job's
  logs, a few minutes before the failure), not `kafka-console-consumer` through `kubectl exec`. If you
  use the console anyway, `LC_ALL=C` and `--formatter-property`.
- To confirm a fix: end offsets of the output topics before and ~20 s later. If they grow and the job
  stays `RUNNING`, that's enough; no per-partition scripts or unique-ID counts.

## Flink SQL on our platform

We use Confluent Platform for Apache Flink (CMF), not Confluent Cloud: environment `demo-env`,
compute pool `pool`, catalog `kafka-cat`, database `local`. Every Kafka topic is a table and its
columns come from the topic's Schema Registry subject.

- New output: a single `CREATE TABLE` with the columns and `DISTRIBUTED INTO 3 BUCKETS`. Flink creates
  the topic and registers the Avro schema itself, so don't create the topic or register the schema
  beforehand (a topic without a schema shows up as raw bytes). No `IF NOT EXISTS` and no
  `CREATE TABLE ... AS SELECT` (not supported here).
- Durability of the topics Flink creates: by default they get replication factor 1 and infinite
  retention, weaker than `payments.v1`. Add to the `CREATE TABLE`
  `WITH ('kafka.replication-factor'='3', 'kafka.retention.time'='7 d')`. These are the only topic
  options Flink accepts here (it rejects `min.insync.replicas`): set that afterwards with
  `alter-topic-config` on the created topic, as for `payments.v1`.
- Then a continuous `INSERT INTO ... SELECT`. Read only new data with
  `/*+ OPTIONS('scan.startup.mode'='latest-offset') */` on the source table.
- To restart a job, delete its statement and run only the `INSERT INTO` again: the output table
  already exists. `DROP TABLE` deletes the topic and its schema: ask before running it.
- Every table already has a time attribute with a watermark, `$rowtime` (the Kafka record timestamp).
  A table or CTE is passed to `TABLE ...` by name: no subquery and no `OPTIONS` hint inside. Computed
  columns, `WATERMARK` clauses and `ALTER TABLE` on existing tables don't work here: don't try them.
- Each statement's errors arrive as long Java stack traces: read the first line (the root cause) and
  `list_flinkstatementexceptions`, not the whole trace.
- A new statement stays `PENDING` for 30 to 60 seconds while its own Flink cluster starts: wait for
  `RUNNING` before diagnosing anything.
