# payments-platform

Services that publish payment events to Kafka, and the fraud detection built on top of them.
The repo holds the services' code; in production they run as a deployment of the platform team.

| Service | Owner | Publishes to |
|---|---|---|
| `producers/checkout-service` | Web checkout team | `payments.raw` |
| `producers/mobile-gateway` | Mobile team (acquired last year) | `payments.raw` |
| `producers/partner-api` | Partnerships team | `payments.raw` |

## Platform

| | |
|---|---|
| Kafka | Confluent Platform 8.4 on Kubernetes (Confluent for Kubernetes); bootstrap `127.0.0.1:30092`, SASL_PLAINTEXT / PLAIN |
| Schema Registry | `http://localhost:18081` |
| Stream processing | Confluent Platform for Apache Flink (CMF), environment `demo-env` |
| Java / build | Java 21, Maven |
| Java clients | `org.apache.kafka:kafka-clients` / `kafka-streams` `8.4.0-ccs`, `io.confluent:kafka-avro-serializer` / `kafka-streams-avro-serde` `8.4.0` (repository `https://packages.confluent.io/maven/`), Avro `1.12.1` |
| Kafka Streams | Native DLQ (KIP-1034): `errors.dead.letter.queue.topic.name` with `LogAndContinueExceptionHandler` (deserialization) and `LogAndContinueProcessingExceptionHandler` (processing); the original record goes to the DLQ with the reason in the `__streams.errors.*` headers |
| Java logging | Kafka 8.4 uses SLF4J 1.7: `org.slf4j:slf4j-simple:1.7.36` (a 2.x binding logs nothing) |
| Python | `confluent-kafka[avro,schemaregistry]==2.16.0`, installed in `.venv/` |
| Currency | EUR |
