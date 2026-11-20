# payments-platform: convenciones del equipo

- Java 21 y Maven para servicios nuevos (versiones de los clientes en el README); los productores son Python.
- Los servicios leen su conexión a Kafka de variables de entorno, nunca del código:
  `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`
  (protocolo `SASL_PLAINTEXT`, mecanismo `PLAIN`) y `SCHEMA_REGISTRY_URL`.
  En producción las inyecta el pipeline. En local, `.env` tiene credenciales de desarrollo del
  clúster local: cárgalo, no lo subas nunca al repo y no imprimas los secretos. No necesitas leerlo, ni
  `.mcp.json` ni `config.yaml`: los datos de conexión están aquí y en el README.
- La plataforma corre en un clúster Kubernetes local que solo aloja Confluent Platform y Flink.
  `kubectl` ya apunta a él (`KUBECONFIG` está definido; contexto `kind-ai-dev`). Todo está en el
  namespace `confluent`, gestionado por Confluent for Kubernetes (CFK). Cambia topics, su
  configuración, esquemas y statements de Flink con las herramientas MCP de Confluent
  (`create-topics`, `alter-topic-config`, `create-schema`, las de CMF): nos piden aprobación y dejan
  rastro. Usa `kubectl` solo para mirar (pods, logs, eventos, recursos CFK), nunca para aplicar ni
  borrar. Pregunta antes de borrar nada. No ejecutes `docker`.
- Ninguna aplicación corre en el clúster. Nuestros servicios corren en este portátil: se construyen
  desde este repo y se lanzan en segundo plano con las credenciales de `.env`. Para poder pararlos
  después: `nohup <comando> > .run/<nombre>.log 2>&1 & echo $! > .run/<nombre>.pid` (crea `.run/`).
  Para los tests puntuales, páralos al terminar; un servicio que los pasos siguientes necesitan se
  deja en marcha (y lo dices).
- Los tres servicios heredados (`legacy-checkout-service`, `legacy-mobile-gateway`,
  `legacy-partner-api` en `ps`) son el tráfico real de producción hacia `payments.raw`, operado por
  el equipo de plataforma: nunca los pares, reinicies ni mates. Nuestros cambios solo les llegan con
  un despliegue que tarda semanas.
- Python: `.venv/` (ignorado por git) ya tiene `confluent-kafka[avro,schemaregistry]`; usa
  `.venv/bin/python` en vez de crear otro entorno.
- Seguimos los Confluent Agent Skills de `.claude/skills/`: carga el que corresponda antes de empezar
  el trabajo (apps Kafka Streams: `kafka-streams-programming`; clientes Python:
  `developing-kafka-python-client`; esquemas y etiquetado de PII: `kafka-schema-registry`; ajuste y
  dimensionamiento: `confluent-tuning-advisor`). Un skill ya cargado en esta conversación no hace falta
  volver a cargarlo.

## Servicios Java

- Maven, un único jar ejecutable (`maven-shade-plugin`) y `slf4j-simple` para los logs; la
  configuración, por variables de entorno. Aquí no despliegan en el clúster, así que sin Dockerfile,
  manifiestos de Kubernetes, health checks ni Logback: eso lo pone el equipo de plataforma.
- Avro contra el esquema ya registrado: `auto.register.schemas=false` y `use.latest.version=true`.
  Un servicio que solo transforma usa `GenericRecord` con ese esquema, sin generar clases.
- Kafka Streams: la dead letter queue es la nativa (KIP-1034, ver README); exactly-once cuando un
  pago no puede perderse ni duplicarse.

## Cómo comprobar tu trabajo

- `payments.raw` se escribe sin parar, así que un topic nunca se queda en silencio: `poll()` siempre
  devuelve algo. Un script que lea un topic lee un número fijo de registros, o se detiene en cuanto
  cada partición alcanza los end offsets tomados al empezar.
- Toda comprobación ad hoc va bajo `timeout 30`. Si necesita más, es la comprobación equivocada.
- Demuestra que algo funciona con las herramientas de Confluent: lag de grupos, offsets de
  particiones y unos pocos registros decodificados. Sin scripts de reconciliación de topics enteros
  ni sondas de medición salvo que se pidan; razona desde la configuración y las métricas actuales.
- Tests solo los que el cambio necesita: unos pocos casos, no una suite exhaustiva. No escribas
  READMEs ni documentación salvo que se pida; el resumen de tu respuesta basta.
- Lanza a la vez lo que sea independiente (servicios, jobs de Flink) y compruébalo junto después.
- Las respuestas se leen en una pantalla compartida: primero el resultado, luego lo que debemos saber.
  Como mucho unas 20 líneas (40 para una revisión o un dimensionamiento): una tabla cuando haya una
  lista, viñetas cortas, sin repetir detalles. Ofrece más profundidad en vez de escribirla.
- Ante un incidente: estado actual, causa raíz, arreglo mínimo y seguro, qué se ha perdido (si algo)
  y cómo evitar que se repita. Diagnostica con las herramientas de lectura antes de cambiar nada.
- Para localizar un registro corrupto o que no es Avro en un topic: `consume-messages` de mcp-confluent
  con `valueFormat.disableSchemaRegistry` desde un timestamp (el de «Restoring…» en los logs del job de
  Flink, unos minutos antes del fallo), no `kafka-console-consumer` por `kubectl exec`. Si aun así usas
  la consola, `LC_ALL=C` y `--formatter-property`.
- Para confirmar un arreglo: end offsets de los topics de salida antes y ~20 s después. Si crecen y el
  job sigue `RUNNING`, basta; sin scripts por partición ni recuentos de IDs únicos.

## Flink SQL en nuestra plataforma

Usamos Confluent Platform for Apache Flink (CMF), no Confluent Cloud: entorno `demo-env`, pool de
cómputo `pool`, catálogo `kafka-cat`, base de datos `local`. Cada topic de Kafka es una tabla y sus
columnas salen del subject de Schema Registry del topic.

- Salida nueva: un solo `CREATE TABLE` con las columnas y `DISTRIBUTED INTO 3 BUCKETS`. Flink crea
  el topic y registra el esquema Avro él mismo, así que no crees antes el topic ni registres el
  esquema (un topic sin esquema aparece como bytes en bruto). Sin `IF NOT EXISTS` y sin
  `CREATE TABLE ... AS SELECT` (no está soportado aquí).
- Durabilidad de los topics que crea Flink: por defecto salen con replication factor 1 y retención
  infinita, peores que los de `payments.v1`. Añade al `CREATE TABLE`
  `WITH ('kafka.replication-factor'='3', 'kafka.retention.time'='7 d')`. Son las únicas opciones
  de topic que acepta Flink aquí (no admite `min.insync.replicas`): ese valor se fija después con
  `alter-topic-config` sobre el topic ya creado, igual que en `payments.v1`.
- Después, un `INSERT INTO ... SELECT` continuo. Lee solo datos nuevos con
  `/*+ OPTIONS('scan.startup.mode'='latest-offset') */` sobre la tabla de origen.
- Para relanzar un job, borra su statement y lanza de nuevo solo el `INSERT INTO`: la tabla de salida
  ya existe. `DROP TABLE` borra el topic y su esquema: pregunta antes de ejecutarlo.
- Cada tabla ya tiene un atributo de tiempo con watermark, `$rowtime` (el timestamp del registro
  Kafka). Una tabla o CTE se pasa a `TABLE ...` por nombre: sin subconsulta y sin hint `OPTIONS`
  dentro. Columnas calculadas, cláusulas `WATERMARK` y `ALTER TABLE` sobre tablas existentes no
  funcionan aquí: no los intentes.
- Los errores de cada statement llegan como trazas Java largas: lee la primera línea (la causa raíz)
  y `list_flinkstatementexceptions`, no la traza entera.
- Un statement nuevo está `PENDING` entre 30 y 60 segundos mientras arranca su propio clúster Flink:
  espera a `RUNNING` antes de diagnosticar nada.
