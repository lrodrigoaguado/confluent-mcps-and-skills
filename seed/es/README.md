# payments-platform

Servicios que publican eventos de pago en Kafka, y la detección de fraude que se construye encima.
El repo tiene el código de los servicios; en producción corren como despliegue del equipo de plataforma.

| Servicio | Responsable | Publica en |
|---|---|---|
| `producers/checkout-service` | Equipo de checkout web | `payments.raw` |
| `producers/mobile-gateway` | Equipo móvil (adquirido el año pasado) | `payments.raw` |
| `producers/partner-api` | Equipo de partners | `payments.raw` |

## Plataforma

| | |
|---|---|
| Kafka | Confluent Platform 8.4 sobre Kubernetes (Confluent for Kubernetes); bootstrap `127.0.0.1:30092`, SASL_PLAINTEXT / PLAIN |
| Schema Registry | `http://localhost:18081` |
| Procesamiento de streams | Confluent Platform for Apache Flink (CMF), entorno `demo-env` |
| Java / build | Java 21, Maven |
| Clientes Java | `org.apache.kafka:kafka-clients` / `kafka-streams` `8.4.0-ccs`, `io.confluent:kafka-avro-serializer` / `kafka-streams-avro-serde` `8.4.0` (repositorio `https://packages.confluent.io/maven/`), Avro `1.12.1` |
| Kafka Streams | DLQ nativa (KIP-1034): `errors.dead.letter.queue.topic.name` con `LogAndContinueExceptionHandler` (deserialización) y `LogAndContinueProcessingExceptionHandler` (procesado); el registro original va a la DLQ con el motivo en las cabeceras `__streams.errors.*` |
| Logs Java | Kafka 8.4 usa SLF4J 1.7: `org.slf4j:slf4j-simple:1.7.36` (un binding 2.x no escribe nada) |
| Python | `confluent-kafka[avro,schemaregistry]==2.16.0`, instalado en `.venv/` |
| Moneda | EUR |
