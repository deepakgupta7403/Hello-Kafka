# HelloKafka — Spring Boot + Apache Kafka, end to end

A single repository that teaches Kafka by example. It is a small e‑commerce
style service: you POST orders / payments / notifications over REST, the
service publishes them to Kafka topics, and a handful of consumers in the
same service process them — each consumer demonstrates a different Kafka
pattern (manual ack, batch, filtering, retry + DLT, transactions, fan‑out).

If you read this file top to bottom you will know:

1. What Kafka is and how it works.
2. How a Spring Boot service produces and consumes messages.
3. Every important production setting (idempotence, acks, manual ack,
   error handlers, DLT, transactions, isolation level) and *why* it matters.
4. How to run, exercise, and observe the project locally.

---

## 0. Heads-up: Spring Boot 4 dropped Kafka auto-config

Boot 4 no longer ships a Kafka auto-configuration module, so this project
wires everything by hand in `config/` (producer factory, consumer factories,
topic beans, error handler, DLT recoverer, transaction manager). That's
actually a *feature* for a teaching repo — every setting is visible Java
code rather than hidden behind `spring.kafka.*` defaults.

All app settings live under `app.kafka.*` in `application.yaml` and bind to
`config/AppKafkaProperties.java`.

---

## 1. Kafka in one page

Kafka is a **distributed, append‑only log** with a publish/subscribe API.
Everything else is built on that idea.

| Term | Meaning |
| ---- | ------- |
| **Broker** | A Kafka server. A cluster is one or more brokers. |
| **Topic** | A named stream of records (think "table" but ordered + append-only). |
| **Partition** | A topic is split into N partitions. Each partition is an ordered log. Order is guaranteed **within** a partition, never across. |
| **Offset** | Position of a record inside a partition (monotonic `long`). |
| **Producer** | Client that appends records to a topic. |
| **Consumer** | Client that reads records from a topic. |
| **Consumer Group** | A set of consumers that share the work of a topic. Each partition is assigned to exactly one consumer in the group. Adding consumers ⇒ more parallelism, up to the partition count. |
| **Replication factor** | How many brokers hold a copy of each partition (durability). |
| **Leader / ISR** | One replica is the leader; in-sync replicas (ISR) follow it. Acks=all waits for all ISR. |
| **Key** | Optional record key. Same key ⇒ same partition ⇒ preserved ordering for that key. |
| **Headers** | Arbitrary `Map<String,byte[]>` carried with each record (trace ids, schema versions, ...). |
| **Retention** | Records stay in the topic for a time / size limit (default 7 days), regardless of whether they were consumed. |
| **Compaction** | Alternative retention where the broker keeps only the *latest* record per key. |
| **DLT** | "Dead Letter Topic" — where records that failed N times end up so humans can look at them. |
| **Transactional producer** | A producer that can publish multiple records atomically (all or none). Pairs with `isolation.level=read_committed` on the consumer. |
| **Exactly‑once** | Idempotent producer + transactions + read_committed = effectively no duplicates and no partial writes. |

Mental model: a topic is a **shared, durable, replayable log**. Producers
append; consumers read at their own pace and remember their position (offset)
per partition. That's the whole thing.

---

## 2. What this project demonstrates

| Feature | Where to look |
| ------- | ------------- |
| Programmatic topic creation with partitions / retention | `config/KafkaTopicConfig.java` |
| Idempotent + compressed producer | `config/KafkaProducerConfig.java` |
| Transactional producer (atomic multi-send) | `KafkaProducerConfig` + `OrderEventProducer#publishAllInTransaction` |
| JSON serializer / deserializer with type safety | producer + consumer configs |
| `ErrorHandlingDeserializer` (poison-pill protection) | `KafkaConsumerConfig#consumerProps` |
| Manual acknowledgment, at-least-once | `OrderEventConsumer` |
| Custom partition key + headers + send callback | `OrderEventProducer#publish` |
| Multiple consumer groups (fan-out) | `OrderEventConsumer` vs `OrderAuditConsumer` |
| Batch consumer | `PaymentBatchConsumer` |
| Inline filtering | `NotificationConsumer` (priority check) |
| `@RetryableTopic` non-blocking retry + auto-DLT | `NotificationConsumer` |
| Blocking retry + `DeadLetterPublishingRecoverer` | `KafkaConsumerConfig#defaultErrorHandler` + `OrderDltConsumer` |
| `DefaultErrorHandler` with exponential backoff and non-retryable exceptions | `KafkaConsumerConfig#defaultErrorHandler` |
| Concurrency (multiple consumer threads per listener) | container factories |
| `isolation.level=read_committed` on the consumer side | `KafkaConsumerConfig#consumerProps` |
| Bean Validation on REST DTOs + global exception handler | `dto/*`, `GlobalExceptionHandler` |
| Actuator health + custom `/api/health/kafka` | `KafkaHealthController`, `application.yaml` |

---

## 3. Architecture

```
                  +----------------------------------+
   HTTP           |          Spring Boot app         |
   ------>        |                                  |
                  |  Controllers  ->  Producers  ----+----> Kafka topics
                  |                                  |       orders.events
                  |  Consumers   <-  KafkaListener <-+----   payments.events
                  |                                  |       notifications.events
                  +----------------------------------+       *-retry-*, *.DLT
                                                              (auto-created)
```

Topics used:

| Topic | Partitions | Purpose |
| ----- | ---------- | ------- |
| `orders.events` | 3 | Main business events. |
| `orders.events.DLT` | 3 | Dead-letter for orders that exhausted retries. |
| `payments.events` | 6 | Consumed in **batches**. |
| `notifications.events` | 3 | Filtered + `@RetryableTopic`. Spring creates `notifications.events-retry-0`, `notifications.events-retry-1`, ... and `notifications.events-dlt` automatically. |

---

## 4. Project layout

```
src/main/java/in/deepak/hellokafka/
├── HelloKafkaApplication.java          # @SpringBootApplication
├── config/
│   ├── KafkaTopicConfig.java           # NewTopic beans (topic-as-code)
│   ├── KafkaProducerConfig.java        # default + transactional producers
│   └── KafkaConsumerConfig.java        # consumer factories, container factories,
│                                       # error handler, DLT recoverer
├── model/                              # Event payloads (DTOs on the wire)
│   ├── OrderEvent.java
│   ├── PaymentEvent.java
│   ├── NotificationEvent.java
│   └── OrderStatus.java
├── dto/                                # REST request/response DTOs
│   ├── CreateOrderRequest.java
│   ├── CreatePaymentRequest.java
│   ├── CreateNotificationRequest.java
│   └── ApiResponse.java
├── producer/
│   ├── OrderEventProducer.java         # key, headers, callbacks, tx send
│   ├── PaymentEventProducer.java
│   └── NotificationEventProducer.java
├── consumer/
│   ├── OrderEventConsumer.java         # manual ack, retry -> DLT
│   ├── OrderAuditConsumer.java         # fan-out via 2nd consumer group
│   ├── PaymentBatchConsumer.java       # batch listener
│   ├── NotificationConsumer.java       # filter + @RetryableTopic + @DltHandler
│   └── OrderDltConsumer.java           # reads the DLT and logs the failure
├── service/
│   └── OrderService.java
└── controller/
    ├── OrderController.java
    ├── PaymentController.java
    ├── NotificationController.java
    ├── KafkaHealthController.java
    └── GlobalExceptionHandler.java
```

---

## 5. Run it locally

### 5.1 Start Kafka

```bash
docker compose up -d
```

This brings up Apache Kafka in KRaft mode on `localhost:9092` and the
Kafka UI on http://localhost:8085 (handy: you can see topics, partitions,
consumer-group lag, and even publish records by hand).

### 5.2 Start the app

```bash
./mvnw spring-boot:run
```

Or from your IDE — just run `HelloKafkaApplication`.

The app will:
* connect to `localhost:9092`,
* ensure all topics exist (via `KafkaAdmin` + `NewTopic` beans),
* start every `@KafkaListener` container,
* expose REST on http://localhost:8080.

### 5.3 Smoke check

```bash
curl http://localhost:8080/api/health/kafka
curl http://localhost:8080/actuator/health
```

---

## 6. REST API & end-to-end demos

All endpoints return the same envelope:

```json
{ "success": true, "message": "...", "data": { ... }, "timestamp": "..." }
```

### 6.1 Create an order (single record, manual-ack consumer)

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-100","product":"laptop","quantity":1,"amount":1299.99}'
```

What happens:
1. `OrderController` validates the body and calls `OrderService`.
2. `OrderService` builds an `OrderEvent`, publishes it via `OrderEventProducer`
   keyed on `orderId` with `event-type`, `schema-version`, `trace-id` headers.
3. `OrderEventConsumer` picks it up on `orders.events`, logs `partition / offset`,
   processes it, and **then** calls `ack.acknowledge()` — at-least-once.
4. `OrderAuditConsumer` (different group) also receives the same record and
   logs it independently — that's a **fan-out**.

### 6.2 Trigger the retry-then-DLT path

```bash
# customerId ending with "-fail" causes the consumer to throw on CANCELLED status.
curl -X POST "http://localhost:8080/api/orders/abc-123/cancel?customerId=C-1-fail"
```

What happens:
1. Consumer throws `IllegalStateException`.
2. `DefaultErrorHandler` retries with exponential backoff (~1s, 2s, 4s).
3. After the 3rd retry the `DeadLetterPublishingRecoverer` republishes the
   record to `orders.events.DLT` with `kafka_dlt-*` headers.
4. `OrderDltConsumer` reads the DLT and logs the failure cause.

You will see clear `Retry #N for record ...` log lines, then a DLT log line.

### 6.3 Trigger a non-retryable failure (poison record)

```bash
# quantity=0 -> IllegalArgumentException -> DLT immediately (no retries)
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-200","product":"x","quantity":-1,"amount":1}'
```

Validation actually catches `-1` first (HTTP 400). To exercise the
non-retryable consumer path, publish from Kafka UI a JSON payload where
`quantity <= 0` directly to the topic.

### 6.4 Exercise the batch consumer

```bash
curl -X POST "http://localhost:8080/api/payments/load?count=200&orderId=O-1"
```

The single `@KafkaListener` on `payments.events` receives `List<ConsumerRecord<...>>`
chunks. The log line `[payments] received batch of N records` shows how many
records arrived per poll. Increase `count` to see Kafka's natural batching.

### 6.5 Filter + retry-topic for notifications

```bash
# This one is filtered out by the consumer (priority != "high"):
curl -X POST http://localhost:8080/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"recipient":"a@b.com","channel":"EMAIL","message":"hi","priority":"low"}'

# This one is processed:
curl -X POST http://localhost:8080/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"recipient":"a@b.com","channel":"EMAIL","message":"important","priority":"high"}'

# This one fails 4 times and then lands on the auto-created DLT
# (look for "[notifications.DLT] ..." in the logs):
curl -X POST http://localhost:8080/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"recipient":"a@b.com","channel":"EMAIL","message":"boom","priority":"high"}'
```

Spring auto-creates `notifications.events-retry-0`, `-retry-1`, `-retry-2`, and
`notifications.events-dlt` for you (open Kafka UI to see them).

### 6.6 Atomic multi-send (transactional producer)

```bash
curl -X POST "http://localhost:8080/api/orders/bulk?count=5" \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-300","product":"book","quantity":1,"amount":12.50}'
```

All 5 events are sent inside a single Kafka transaction. With
`isolation.level=read_committed` on the consumer side, downstream consumers
only see them once the transaction commits — never a half-finished batch.

---

## 7. Configuration deep-dive

### 7.1 Producer: best-practice settings (and why)

| Setting | Value | Why |
| ------- | ----- | --- |
| `acks` | `all` | Wait for all in-sync replicas. Durability over latency. |
| `enable.idempotence` | `true` | The broker dedupes retried sends so a network hiccup never creates duplicates. |
| `retries` | `10` | Retry transient errors; safe because idempotent. |
| `max.in.flight.requests.per.connection` | `5` | Highest value that still preserves ordering when idempotence is on. |
| `linger.ms` | `20` | Wait up to 20ms to batch outbound records. Throughput ↑, latency tiny ↑. |
| `batch.size` | `32768` | 32 KB target batch. |
| `compression.type` | `lz4` | CPU-cheap compression. Snappy / zstd are also fine. |
| `delivery.timeout.ms` | `120000` | Hard upper bound on a single send (includes retries). |

### 7.2 Consumer: best-practice settings (and why)

| Setting | Value | Why |
| ------- | ----- | --- |
| `enable.auto.commit` | `false` | We control commits explicitly. Auto-commit can lose messages on crash. |
| `auto.offset.reset` | `earliest` | If a new group has no committed offset, start at the beginning (safer for analytics; pick `latest` for "from now on" semantics). |
| `value.deserializer` | `ErrorHandlingDeserializer` wrapping `JsonDeserializer` | A poison pill (bad JSON) is captured as a `DeserializationException` instead of crashing the consumer loop. |
| `isolation.level` | `read_committed` | Only see records from committed transactions. |
| `max.poll.records` | 50 (or 200 for the batch listener) | Cap work-per-poll so processing fits inside `max.poll.interval.ms`. |
| `session.timeout.ms` | `30000` | Broker declares the consumer dead after this. |
| `heartbeat.interval.ms` | `10000` | Heartbeats must be ~1/3 of session timeout. |

### 7.3 Listener container

| Setting | Value | Why |
| ------- | ----- | --- |
| `ack-mode` | `MANUAL_IMMEDIATE` | Offset is committed immediately when `ack.acknowledge()` is called. |
| `concurrency` | `3` | Three consumer threads (and three KafkaConsumers) per listener. Capped by partition count. |
| `missing-topics-fatal` | `false` | Don't kill the app if a topic isn't there yet (Spring will create it). |

### 7.4 Delivery semantics — the choice

| Semantic | How to get it | What you give up |
| -------- | ------------- | ---------------- |
| **At-most-once** | `enable.auto.commit=true`, ack before work | May lose records on crash. |
| **At-least-once** | `enable.auto.commit=false`, ack **after** work succeeds | Duplicates possible — handlers must be idempotent. |
| **Effectively exactly-once** | Idempotent + transactional producer, `read_committed` consumer, commit consumer offsets *inside* the transaction (`KafkaTransactionManager`) | Higher latency + write-amplification. |

This project demonstrates **at-least-once** end-to-end with a transactional
producer available for the multi-send case.

### 7.5 Error handling — two flavours

* **Blocking retry** (`DefaultErrorHandler` + `DeadLetterPublishingRecoverer`):
  retries on the same thread with backoff; the partition is paused during
  retry. Simple, but a slow record blocks the whole partition.
* **Non-blocking retry** (`@RetryableTopic`): Spring forwards a failing record
  to a separate retry topic with a delay, freeing the main listener to keep
  going. Better for high-throughput pipelines.

This project uses the blocking strategy for orders/payments and the
non-blocking strategy for notifications, so you can see both.

---

## 8. Useful Kafka UI / CLI checks

After running the demos, inspect with:

* Kafka UI → http://localhost:8085 (topics, partitions, consumer-group lag,
  read messages, publish a hand-crafted record to test edge cases).
* List topics from inside the container:
  ```
  docker exec -it hello-kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
  ```
* Read a topic from the start:
  ```
  docker exec -it hello-kafka kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic orders.events --from-beginning
  ```
* See consumer-group offsets / lag:
  ```
  docker exec -it hello-kafka kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --all-groups
  ```

---

## 9. Production checklist

Things that this project deliberately keeps simple but you must address before
shipping:

* **Schema management** — use a schema registry (Confluent / Apicurio) with
  Avro or Protobuf, not JSON. JSON is great for learning; bad for evolution.
* **Replication factor 3** on every topic (we use 1 for local).
* **`min.insync.replicas = 2`** with `acks=all` to survive a broker loss
  without data loss.
* **Authentication / authorization** — SASL (PLAIN / SCRAM / OAUTHBEARER) +
  TLS + ACLs. Never run a plaintext broker outside a private network.
* **Monitoring** — JMX → Prometheus → Grafana. Watch consumer lag, ISR
  shrinks, request latency.
* **Idempotent consumers** — at-least-once will redeliver. Make the handler
  safe to run twice (DB upserts, idempotency keys, ...).
* **Unique transactional id per instance** — append the pod / host id to
  `transaction-id-prefix`. Otherwise replicas fence each other.
* **Partition count = max parallelism** — you can add more partitions later,
  but only into the future; existing key→partition mappings change.
* **Backpressure** — if your handler is slower than `max.poll.interval.ms`,
  the broker boots the consumer and triggers a rebalance. Tune `max.poll.records`
  + processing time, or move to a thread pool with manual ack.

---

## 10. Troubleshooting

| Symptom | Likely cause | Fix |
| ------- | ------------ | --- |
| `Connection refused` to `localhost:9092` | Kafka isn't up | `docker compose up -d`, wait ~10s, check `docker logs hello-kafka`. |
| `org.apache.kafka.common.errors.SerializationException` | Producer/consumer disagree on serializer | Both must use JSON (`JsonSerializer` ↔ `JsonDeserializer`). |
| `ClassNotFoundException` / `Could not deserialize ...` | `__TypeId__` header points at a class the consumer doesn't have | Either match packages or set `spring.json.use.type.headers=false` and `spring.json.value.default.type=...` (we do the latter). |
| Records sit in topic but consumer never gets them | Wrong `group.id`, or `auto.offset.reset=latest` with no new records | Check group + reset; use Kafka UI's "messages" view to confirm records exist. |
| `Member ... has left the group` | Handler took longer than `max.poll.interval.ms` | Reduce work per poll or increase the interval. |
| Duplicate records in DB | At-least-once delivery + non-idempotent handler | Add an idempotency key, or switch to transactional consume-process-produce. |
| Transactions throw `ProducerFencedException` | Two producers with the same `transactional.id` | Make `transaction-id-prefix` unique per instance. |

---

## 11. Glossary cheat sheet

* **Offset** — record's position in a partition. Consumers commit offsets
  to remember "where I was".
* **Rebalance** — partitions are reassigned when consumers join / leave /
  die. The listener pauses briefly during a rebalance.
* **Lag** — `latest offset on the partition` minus `consumer's committed offset`.
  Growing lag = consumer is slower than producer.
* **Compacted topic** — broker keeps only the latest record per key. Good for
  state snapshots (e.g. "current price of SKU X").
* **Tombstone** — a record with `null` value on a compacted topic. Tells the
  broker to forget that key.
* **DLT** — Dead Letter Topic: where messages that exhausted retries go.
* **EOS (Exactly-Once Semantics)** — idempotent producer + transactions +
  `read_committed`.

---

Happy streaming. Open Kafka UI, fire some curls, watch the logs — that is by
far the fastest way to make the concepts click.
