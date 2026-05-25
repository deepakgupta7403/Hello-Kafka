# Kafka Explained — a learning website

A self-contained website that explains Apache Kafka visually, paired with full
documentation that uses the **HelloKafka** Spring Boot project as a reference.

## How to open it

No build step is needed — everything is plain HTML, CSS, and JS.

**Option A — double-click**
Open `kafka-website/index.html` in any modern browser.

**Option B — quick local server (recommended)**
```powershell
# from the project root
cd kafka-website
python -m http.server 8000
# then visit http://localhost:8000
```

## What's inside

| File           | Purpose                                                                 |
|----------------|-------------------------------------------------------------------------|
| `index.html`   | Landing page — hero, architecture, concepts, use cases, playground.     |
| `docs.html`    | Full documentation with side navigation and scroll-spy.                 |
| `styles.css`   | Design system, dark/light theming, layout, components.                  |
| `script.js`    | Theme toggle, code-copy buttons, scroll-spy, interactive playground.    |

## Features

- **Visual hero** with an animated producer → broker → consumer pipeline.
- **Architecture diagram** showing brokers, partitions, leader/replica layout.
- **Eight core concepts** with short, scannable explanations.
- **Interactive partition playground** — type a key, watch Kafka's actual
  partitioner (FNV-1a hash → modulo) decide where the record lands.
- **Documentation pages** covering installation, CLI, Spring Boot integration
  (producers, consumers, DLT/error handling), production best practices,
  monitoring, and an FAQ.
- **Dark / light theme** with `localStorage` persistence.
- **Copy-to-clipboard** on every code block.
- **Sticky sidebar with scroll-spy** on the docs page.

## Topics covered

- What Kafka is and why it exists
- KRaft mode (no ZooKeeper)
- Topics, partitions, offsets, keys
- Producer delivery semantics (`acks`, idempotence)
- Consumers, consumer groups, rebalancing
- Replication, ISR, `min.insync.replicas`
- CLI cheatsheet for topics / producers / consumers / groups
- Spring Boot + `spring-kafka` setup
- Producer example using the HelloKafka `OrderEventProducer`
- `@KafkaListener` consumer with manual acks
- Error handling with `DefaultErrorHandler` and dead-letter topics
- Production best practices and what to monitor

## How it ties back to the codebase

The docs reference real classes from `src/main/java/in/deepak/hellokafka/`:

- `producer/OrderEventProducer.java` — keyed publishes for ordered streams.
- `consumer/OrderEventConsumer.java` — manual-ack listener pattern.
- `consumer/OrderDltConsumer.java` — handler for the dead-letter topic.
- `config/KafkaProducerConfig.java`, `config/KafkaConsumerConfig.java` —
  producer/consumer factories and error handler beans.
- `docker-compose.yml` — KRaft-mode Kafka + Kafka UI on `localhost:8085`.
