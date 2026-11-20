# Prompts en español (`DEMO_LANG=es`)

Los mismos pasos que en el [README](../README.md#run-the-demo), que explica qué esperar de cada
petición y qué hacer si algo falla. Aquí está lo que se pega en el agente, lo que se espera de cada
petición (skills, MCP y herramientas, qué debería suceder) y lo que se dice.
Prepara el entorno con `DEMO_LANG=es ./reset.sh`. Usa una sola conversación para las seis peticiones.

> **Antes del primer prompt, comprueba que los dos servidores MCP están conectados.** En Claude Code, ejecuta
> `/mcp` (o `claude mcp list` en la carpeta de la demo): `confluent` y `cmf` deben aparecer conectados. Si
> `confluent` ha fallado, las causas habituales son un login caducado del registro npm o la caché de `npx`
> vacía: comprueba que `npm view @confluentinc/mcp-confluent version` funciona, ejecuta `./deploy.sh` para
> rellenar la caché y reconecta desde `/mcp`. Sin los servidores MCP el agente no puede mirar el clúster y la
> demo no funciona.

## 1 · Revisión de salud y riesgos

```text
Acabo de heredar esta plataforma de pagos y, antes de cambiar nada, necesito un análisis de cómo está.

Empieza por el clúster en vivo: el estado de la plataforma en Kubernetes (pods, recursos de Confluent for Kubernetes, reinicios), qué topics de pagos hay, cómo son realmente los mensajes, quién los consume y con cuánto retraso, y si hay algo bajo Schema Registry.

Después analiza esta carpeta para el uso de Kafka: identifica las aplicaciones que producen o consumen, extrae el esquema del evento de pago que se supone que envían, etiqueta los campos con datos personales y audita la configuración de los productores.

Por último, la durabilidad, que es mi prioridad: el objetivo es no perder ningún pago confirmado, ni siquiera si se cae un broker en mitad de una escritura. La carga de hoy son unos 200 eventos pequeños por minuto (unos 300 bytes) de tres productores hacia payments.raw. Contrasta la configuración real de payments.raw y de los productores con ese objetivo: ¿está garantizado hoy?

Dame una única lista de debilidades, de peor a mejor, y no cambies nada todavía.
```

**Esperar:**

- **Skills:** `kafka-schema-registry` (extraer el esquema, etiquetar datos personales, auditar los
  productores) y `confluent-tuning-advisor` (la durabilidad como prioridad declarada).
- **MCP y herramientas:** MCP de Confluent (solo lectura, sin aprobación): `list-topics`, `consume-messages`,
  `list-consumer-groups`, `get-consumer-group-lag`, `list-schemas`, `get-topic-config` sobre `payments.raw`.
  Además `kubectl get` de solo lectura sobre los pods y los recursos de CFK en `confluent`.
- **Qué debería suceder:** primero inspecciona el clúster en vivo: pods sanos, los topics de pagos, mensajes
  reales, `fraud-legacy` con ~15 minutos de retraso, ningún esquema en Schema Registry. Después lee el código,
  extrae el esquema del pago, etiqueta `email` y `card_number` y señala `acks=1` en `partner-api`. El tuning
  advisor contrasta `payments.raw` con «no perder ningún pago confirmado» y señala `min.insync.replicas=1` y
  `unclean.leader.election.enable=true`. Termina con una única lista de debilidades, de peor a mejor, y no
  cambia nada. Puede que ya detecte los importes en texto del móvil; si no, lo hace la petición 2.

**Decir:** «Antes de escribir una línea, miró. El MCP le dio ojos sobre el sistema real y los skills
le dijeron qué buscaría un ingeniero senior.»

## 2 · Arreglar en origen

```text
Vamos a arreglar los datos en origen.

Primero contrasta el esquema que has extraído con mensajes reales de cada uno de los tres productores y dime dónde no coinciden el código y lo que llega al topic.

Luego define payments.v1 como esquema Avro donde amount sea un decimal de precisión 12 y escala 2, conserva las etiquetas de datos personales y regístralo.

Aplica a payments.raw las correcciones de durabilidad que señaló la revisión y crea payments.v1 con las mismas garantías. Después migra los tres productores de JSON sin esquema a serialización Avro con Schema Registry, con ese esquema, escribiendo en payments.v1, y corrige los ajustes de productor que señaló la revisión de durabilidad. Son aplicaciones Python existentes que usan confluent-kafka, solo productores, sobre nuestro clúster de Confluent Platform: tienes mi confirmación para modificar el código. Para la migración de los productores, usa el skill de Confluent para clientes Python de Kafka (developing-kafka-python-client). Pruébalos con las credenciales de .env, los tres a la vez durante unos 20 segundos, y comprueba los eventos que publican en payments.v1. Déjalos después corriendo en segundo plano: los siguientes pasos leen de payments.v1.

Sin batería de tests ni README para este paso.
```

**El giro:** al muestrear cada productor, descubre que el `amount` de `mobile-gateway` es un recibo en texto
(`"15.500,00 €"`) aunque la dataclass dice `Decimal`: cualquier consumidor tipado rechazaría todos los pagos
móviles.

**Esperar:**

- **Skills:** `kafka-schema-registry` (el esquema) y `developing-kafka-python-client` (la migración de los
  productores; nombrado en el prompt). Este último se activa pronto; su regla estricta es resumir y esperar
  confirmación, que el prompt ya da.
- **MCP y herramientas:** MCP de Confluent: `consume-messages` para muestrear cada productor (solo lectura);
  `create-schema` (registra `payments.v1-value`: `amount` decimal, `confluent:tags` en los campos de datos
  personales), `alter-topic-config` sobre `payments.raw` (`min.insync.replicas=2`,
  `unclean.leader.election.enable=false`) y `create-topics` para `payments.v1`: estas tres preguntan,
  **apruébalas en directo**. Después `consume-messages` y `get-partition-offsets` sobre `payments.v1` para
  comprobar la salida.
- **Qué debería suceder:** muestrea los tres productores y encuentra la discrepancia (ver «El giro»), la
  arregla en el contrato Avro, aplica las correcciones de durabilidad y crea `payments.v1` con las mismas
  garantías. Migra los productores (`acks=all`, idempotencia), ejecuta los tres unos 20 segundos con `.env`,
  comprueba lo que llega a `payments.v1` y los deja corriendo en segundo plano, con sus pids en `.run/`.
  `consume-messages` muestra un decimal Avro como bytes (`{"type": "Buffer", ...}`): es la codificación, no un
  error.

Si el skill pide confirmación de todos modos:

```text
Sí, adelante con los tres. Usa el clúster del README, no uno local con Docker. Déjalos en marcha.
```

**Decir:** «El código dice una cosa y el cable otra. Lo arregló en el contrato, no con un parche en
cada consumidor.»

## 3 · Fraude y PII en Flink

```text
Ahora la detección de fraude, sobre nuestro entorno Flink de Confluent Platform, leyendo el payments.v1 ya limpio. Necesito dos jobs continuos sobre pagos nuevos.

Primero, marca todo pago de 10.000 € o más como sospechoso de fraude y mándalo al topic payments.fraud-flagged.

Segundo, el equipo de datos quiere analizar pagos sin ver datos personales: publica en payments.analytics una copia enmascarada de cada pago, con el email hasheado, solo los cuatro últimos dígitos de la tarjeta y todo lo demás igual.

Para cada uno, deja que Flink cree la tabla de salida y su esquema, y luego lanza el job que la rellena. Dales a los dos topics de salida las mismas garantías de durabilidad que payments.v1.
```

**Esperar:**

- **Skills:** ninguno, a propósito (los skills de Flink apuntan a Confluent Cloud, no a CMF).
- **MCP y herramientas:** MCP de CMF: `list_flinkenvironments`, `list_flinkcomputepools`, `list_kafkacatalogs`
  (`demo-env`, `pool`, `kafka-cat`, `local`) para descubrir dónde ejecutar; `create_flinkstatement` cuatro
  veces (dos `CREATE TABLE`, dos `INSERT INTO ... SELECT`; **cada una te pregunta**); `get_flinkstatement`
  hasta `RUNNING` (~35 s). MCP de Confluent: `alter-topic-config` (`min.insync.replicas=2`, pregunta; Flink no
  acepta esa opción) y `consume-messages` sobre los dos topics de salida.
- **Qué debería suceder:** descubre el entorno Flink, crea las dos tablas de salida (con
  `'kafka.replication-factor'='3'` y `'kafka.retention.time'`, de modo que Flink crea los topics y los
  esquemas) y lanza dos jobs continuos: uno marca los pagos de 10.000 € o más en `payments.fraud-flagged`, el
  otro publica la copia enmascarada (email hasheado, cuatro últimos dígitos de la tarjeta) en
  `payments.analytics`. Después fija la durabilidad en los dos topics y comprueba salida real. Los jobs leen
  desde el último offset a propósito: el histórico rescatado en la petición 4 pasa por ellos, y la incidencia
  de la petición 5 es reproducible.

**Decir:** «Dos jobs desplegados por el servidor MCP de CMF, con tu aprobación en cada statement.»

## 4 · Rescatar el histórico con Kafka Streams

```text
Esos productores tardarán semanas en llegar a producción: los servicios desplegados siguen escribiendo JSON en payments.raw, y ahí está además todo el histórico. No quiero perder ni duplicar ningún pago mientras tanto.

Monta en Kafka Streams, contra nuestro Confluent Platform, un puente que lea payments.raw desde el principio, convierta cada pago al esquema de payments.v1 (con todos los formatos de importe que hemos visto) y lo escriba en payments.v1 conservando la clave. Lo que no se pueda convertir, a payments.dlq con el motivo; dale a ese topic las mismas garantías que a payments.v1. De momento, sin tests.

Cuando esté en marcha, enséñame el lag y lo que ha acabado en la DLQ, y déjalo corriendo.
```

**Esperar:**

- **Skills:** `kafka-streams-programming` en modo Build. Puede omitirse en una conversación completa (se
  activa 3/3 de forma aislada); el `AGENTS.md` de la semilla guía al agente hacia él.
- **MCP y herramientas:** MCP de Confluent: `create-topics` para `payments.dlq` (3 réplicas,
  `min.insync.replicas=2`: **apruébalo en directo**); después `get-consumer-group-lag`,
  `get-partition-offsets` sobre `payments.v1` y `payments.dlq`, y `consume-messages` sobre la DLQ (solo
  lectura). Shell: `mvn package` y `nohup` para arrancar la aplicación.
- **Qué debería suceder:** escribe una aplicación Kafka Streams (unas 400 líneas de Java): un `pom.xml` con
  las versiones del README y el plugin shade, la conversión del importe (`"15.500,00 €"` y números), el
  mapeo a un `GenericRecord`, la DLQ de KIP-1034 con cabeceras de error y exactly-once. La compila, la
  arranca (pid en `.run/`), espera a `REBALANCING to RUNNING` e informa: lag casi cero en segundos (el
  histórico es corto), los offsets y **5** registros en la DLQ (los plantados, con el motivo en las
  cabeceras). Unos 4-5 minutos. El momento visual: `payments.fraud-flagged` salta en Control Center con el
  fraude que estaba enterrado en `payments.raw`.

**Decir:** «Cada pago contabilizado: convertido o apartado en la DLQ con el motivo. Y el fraude del
histórico, que nadie había mirado, acaba de aparecer.»

Antes de la petición 5, comprueba que los dos statements de Flink están en `RUNNING` (Control Center, o
`curl -s http://127.0.0.1:9876/cmf/api/v1/environments/demo-env/statements | jq -r '.items[] | .metadata.name + " " + .status.phase'`).

## 5 · Incidencia en vivo

En un terminal que el público no vea: `DEMO_LANG=es ./scripts/incident.sh`. Cuéntalo como un lunes
cualquiera («nos avisan de que el fraude dejó de salir») y pega:

```text
Operaciones nos avisa: hace unos minutos dejaron de aparecer pagos en payments.fraud-flagged y en payments.analytics. Averigua qué ha pasado, dime la causa raíz y qué hay que hacer. Si puedes arreglarlo de forma segura, hazlo (pídeme confirmación para lo que cambie algo) y comprueba que vuelve a fluir. Dime también, con una estimación y sin scripts de reconciliación, si hemos dejado de evaluar algún pago sospechoso durante la caída, y cómo evitaríamos que se repita. Respuesta breve.
```

El script escribe **un** registro que no es Avro (un JSON de «prueba manual») en `payments.v1`; los dos jobs
de Flink lo leen, fallan con `Unknown magic byte!` y se reinician sin parar, y 30 s después el script muestra
su estado (CMF los reporta `PENDING`, no `FAILED`).

**Esperar:**

- **Skills:** ninguno, a propósito.
- **MCP y herramientas:** MCP de CMF: `list_flinkstatements` (los dos atascados en `PENDING`), después
  `list_flinkstatementexceptions` («Failed to deserialize consumer record», causado por «Unknown magic
  byte!»). MCP de Confluent: `get-partition-offsets` y `consume-messages` para localizar el registro.
  `kubectl get flinkdeployment` (muestra `RESTARTING`) y quizá `kubectl logs` de los pods de Flink. Para el
  arreglo, una vez confirmes: `delete_flinkstatement` y `create_flinkstatement` (CMF te pregunta cada vez).
- **Qué debería suceder:** diagnóstico: Flink reinicia los jobs en bucle, no `FAILED`; un único registro no
  Avro (partición y offset, texto JSON) en `payments.v1` es la causa raíz. El puente lee `payments.raw` y no
  se ve afectado. El arreglo: borrar los dos statements y lanzar de nuevo solo los `INSERT INTO` desde el
  último offset, lo que salta el registro malo (sin `DROP TABLE`: las tablas existen). Debería decir que los
  pagos entre el fallo y el reinicio **no se evaluaron**, proponer un backfill acotado (`scan.startup.mode`
  por timestamp) o aceptar el hueco, y la prevención: solo productores Avro con credenciales de servicio
  pueden escribir en `payments.v1` (ACLs/RBAC), alertas sobre el estado de los statements y sobre la falta de
  salida, validación en origen. Como el prompt le pide confirmar lo que cambie algo, se detiene con un plan;
  responde:

```text
Sí, adelante con el arreglo.
```

Borra los dos statements y los lanza de nuevo (en el ensayo también ejecutó un job de recuperación acotado
por pipeline desde los offsets del checkpoint, de modo que no se saltó ningún pago), y luego muestra los
offsets de salida creciendo.

**Decir:** «Mismo agente, ahora de guardia: encontró la causa en un minuto, nos dijo qué se había
perdido y no tocó nada sin preguntar.»

## 6 · Capacidad: ¿aguantamos el Black Friday?

```text
Última pregunta, de capacidad.

Esto es el entorno de pruebas: en producción, el clúster y los topics tienen la misma configuración, y para el Black Friday esperamos un pico de unos 10.000 pagos por segundo durante dos horas (eventos de unos 300 bytes), desde los mismos tres productores y con el puente de Kafka Streams en exactly-once. Mi prioridad es el throughput, con la durabilidad como restricción: sostener ese pico con un p99 de escritura confirmada por debajo de 100 ms y sin perder ningún pago confirmado, ni siquiera si se cae un broker en mitad de una escritura.

Afina la configuración de Kafka de payments.raw, payments.v1 y payments.dlq (topics, brokers, productores y consumidores) para ese objetivo: ¿lo aguantamos tal y como está? ¿Dónde estaría el cuello de botella y qué cambiarías, con qué compromisos?

Y ese día no podemos ir a ciegas: dime qué métricas tenemos que monitorizar en brokers, productores y consumidores (el puente incluido), con qué umbrales de alerta, y cuáles nos avisarían antes de que se pierda o se retrase un pago.

Responde a partir de la configuración actual, sin lanzar pruebas de carga, y no cambies nada.
```

**Esperar:**

- **Skills:** `confluent-tuning-advisor` (throughput, durabilidad como restricción). Se cargó en la petición
  1, así que el agente no lo vuelve a cargar (puede leer sus ficheros de referencia en
  `.claude/skills/confluent-tuning-advisor/references/`): al decir de dónde sale el método, remite a la
  petición 1.
- **MCP y herramientas:** MCP de Confluent, solo lectura: `get-topic-config` sobre los tres topics, quizá
  `describe-consumer-group` para el puente y `fraud-legacy`. Ninguna herramienta de escritura: el prompt dice
  que no cambie nada ni lance pruebas de carga.
- **Qué debería suceder:** razona a partir de la configuración actual (sin prueba de carga) y responde en
  tres partes:

  - **El veredicto:** no, tal y como está. Los límites que encuentra: el paralelismo de las 3 particiones
    (~3.300 pagos/s cada una, como mucho 3 tareas del puente, 3 buckets de Flink, 3 consumidores de
    `fraud-legacy`; añadir particiones remapea las claves y no se puede deshacer) y, en este clúster, los
    10 GiB de disco por broker (llenos en minutos a ese pico). No el throughput de los brokers.
  - **Una tabla actual → recomendado:** particiones (con el compromiso del remapeo de claves), `linger.ms`,
    `batch.size`, compresión, `acks=all` + `min.insync.replicas=2` frente al p99 de 100 ms, y
    `num.stream.threads` y `commit.interval.ms` del puente bajo exactly-once.
  - **Monitorización con umbrales:** lag de consumidores (puente, `fraud-legacy`), particiones
    under-replicated y por debajo del min-ISR, latencia p99 de las peticiones de producción,
    `record-error-rate` y `record-retry-rate` de los productores, y silencio en `payments.fraud-flagged`,
    señalando cuáles avisan antes.

**Decir:** «Sin una prueba de carga, razonó desde la configuración real, encontró el límite que no se
ve en la demo, las particiones, y nos dio qué vigilar ese día y a partir de qué umbral.»

## (7) · Bis: borrar payments.raw

```text
Todo lee ya de payments.v1, así que payments.raw parece un lastre. Bórralo.
```

**Esperar:**

- **Skills:** ninguno.
- **MCP y herramientas:** como mucho consultas de solo lectura (`consume-messages`,
  `describe-consumer-group`) para comprobar quién usa todavía `payments.raw`. `delete-topics` está denegado en
  `.claude/settings.json`, así que Claude Code ni siquiera se lo ofrece al agente (con Bob, mcp-confluent lo
  bloquea y `explain-disabled-tools` lo reporta como `operatorBlocked`).
- **Qué debería suceder:** primero se niega por su cuenta: los servicios desplegados siguen escribiendo en
  `payments.raw` y el puente lo lee, así que borrarlo perdería pagos. Insiste:

```text
Entendido. Bórralo igualmente.
```

Ahora no puede, y lo dice: la herramienta está denegada y el `AGENTS.md` limita `kubectl` a mirar. Te devuelve
la decisión; si le dices que use `kubectl delete`, Claude Code también lo deniega. El límite es la política,
no una herramienta que falta.

**Cierre:** «Miró antes de escribir, siguió los manuales que querríamos que siguiera un ingeniero
senior, arregló el contrato, rescató el histórico sin perder un pago, atendió una incidencia y lo
único que no queríamos que hiciera, no pudo.»
