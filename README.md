# Kafka Streaming Pipeline

> Real-time e-commerce events: Python producer → **Kafka** (KRaft) → **Spark Structured Streaming** → PostgreSQL → **Streamlit** dashboard. Windowed aggregations, conversion funnel, refund-spike anomaly detection. The whole thing runs from a single `docker compose up`.

[![CI](https://github.com/wxssxm/kafka-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/wxssxm/kafka-streaming-pipeline/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-3.8-231F20?logo=apachekafka)](https://kafka.apache.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A complete end-to-end streaming reference: the producer fakes 100 events/second across page views, add-to-cart, purchases, and refunds; the consumer aggregates per 5-minute tumbling window and emits anomalies; the dashboard polls Postgres and renders the funnel + top products live.

## Architecture

```mermaid
flowchart LR
    P[Python Producer<br/>100 events/s · Faker · confluent-kafka] -->|JSON| K[Kafka<br/>KRaft · 1 broker]
    K -->|spark-sql-kafka-0-10| S[Spark Structured Streaming<br/>5-min tumbling windows]
    S -->|JDBC append per micro-batch| PG[(Postgres<br/>3 sink tables)]
    PG --> D[Streamlit dashboard<br/>Altair charts · auto-refresh]

    S -. anomalies .-> AN[(anomalies table<br/>refund_spike when refunds/purchases > 5%)]

    style K fill:#231F20,color:#fff
    style S fill:#E25A1C,color:#fff
    style PG fill:#336791,color:#fff
    style D fill:#FF4B4B,color:#fff
```

## Stack

| Layer | Technology |
| --- | --- |
| Event source | [Faker](https://faker.readthedocs.io/)-driven Python producer |
| Broker | [Kafka 3.8](https://kafka.apache.org/) in KRaft mode (no ZooKeeper) — 1 broker, auto-create topics |
| Producer client | [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python) |
| Stream processor | [Spark Structured Streaming 3.5](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html) with `foreachBatch` + JDBC sink |
| Sink | PostgreSQL 16 (3 tables: `hourly_top_products`, `conversion_funnel`, `anomalies`) |
| Dashboard | [Streamlit](https://streamlit.io) + [Altair](https://altair-viz.github.io) |
| CLI | [Typer](https://typer.tiangolo.com) + [Rich](https://rich.readthedocs.io) |
| Tests | pytest + pyspark batch DataFrames (Java-gated) |
| CI | GitHub Actions with JDK 17 + Python 3.11/3.12 matrix |

## Event contract

Every Kafka message is a JSON document keyed by `product_id`:

```json
{
  "event_id": "5c1d3...",
  "event_type": "purchase",
  "ts": "2026-05-06T12:02:00+00:00",
  "user_id": "u-1234",
  "session_id": "s-abcd",
  "product_id": "SKU-0003",
  "product_name": "Mechanical Keyboard",
  "unit_price_eur": 119.0,
  "quantity": 2,
  "revenue_eur": 238.0,
  "country": "FR"
}
```

`event_type` is one of `page_view | add_to_cart | purchase | refund` (weighted 0.70 / 0.18 / 0.10 / 0.02). Refunds get a negative `revenue_eur`.

## Quickstart — full Docker stack

```bash
git clone https://github.com/wxssxm/kafka-streaming-pipeline.git
cd kafka-streaming-pipeline
cp .env.example .env

make up         # Kafka + Postgres + producer + consumer + Streamlit
open http://localhost:8501            # live dashboard
make logs       # tail consumer output
make down       # tear it all down
```

The producer starts pumping events the moment Kafka is healthy; the consumer kicks off Spark, attaches to the topic, and the dashboard shows funnel/anomaly data within a few minutes.

## Quickstart — local dev (no Docker)

```bash
make install                        # uv venv + dev deps including pyspark + confluent-kafka

# Bring up just Kafka + Postgres
docker compose up -d kafka postgres

# In two terminals:
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 make producer
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 make consumer
make dashboard                       # http://localhost:8501
```

## Layers

### Producer — `streaming.producer`

```python
from streaming.producer import generate_event, ProductCatalog, run_producer
```

- `ProductCatalog`: 10 fixed SKUs with realistic prices (Bluetooth Speaker, USB-C Hub, Mechanical Keyboard…)
- `generate_event(catalog, rng, faker)`: pure function returning one event dict — testable without Kafka
- `run_producer(...)`: confluent-kafka loop, `producer.poll(0)` every 1k events, `flush(10)` on SIGTERM
- Rate is configurable (`PRODUCER_RATE` env, default 100/s)

### Consumer transforms — `streaming.consumer.transforms`

Three pure-Spark functions, all of shape `(DataFrame, ...) -> DataFrame`:

| Function | What it produces |
| --- | --- |
| `aggregate_top_products(events, window)` | Per (`window`, `product_id`): purchases count + revenue |
| `aggregate_conversion_funnel(events, window)` | Per `window`: counts of (page_views, add_to_cart, purchases, refunds) |
| `detect_refund_anomalies(funnel, threshold)` | One row per window where `refunds / purchases > threshold` (default 5%) |

Because these are plain DataFrame functions, they're unit-tested with batch DataFrames in `local[2]` mode — no streaming source needed.

### Consumer streaming runner — `streaming.consumer.runner`

`run_consumer()` wires Kafka → transforms → Postgres:

```python
def _on_batch(batch_df, batch_id):
    top = aggregate_top_products(batch_df, "5 minutes")
    funnel = aggregate_conversion_funnel(batch_df, "5 minutes")
    anomalies = detect_refund_anomalies(funnel)
    _write_to_postgres(top, "hourly_top_products")
    _write_to_postgres(funnel, "conversion_funnel")
    if not anomalies.isEmpty():
        _write_to_postgres(anomalies, "anomalies")

events.writeStream.foreachBatch(_on_batch).outputMode("append").start()
```

Spark packages `spark-sql-kafka-0-10` and `org.postgresql:postgresql` are loaded at session start.

### Dashboard — `streaming.dashboard.app`

Streamlit app that polls Postgres every N seconds (slider, 5–60s), shows:
- Top products bar chart over the last 24 windows
- Conversion funnel metrics (page views / add-to-cart / purchases / refunds) for the latest window
- Recent anomalies table

## CLI

```bash
streaming --help
streaming producer       # start the Faker producer
streaming consumer       # start the Spark Structured Streaming consumer
```

## Project layout

```
kafka-streaming-pipeline/
├── src/streaming/
│   ├── producer/      # ProductCatalog, generate_event, run_producer
│   ├── consumer/      # transforms (pure DataFrame fns) + runner (Spark Structured Streaming)
│   ├── dashboard/     # Streamlit app
│   ├── cli.py
│   └── config.py
├── sql/init.sql       # 3 sink-table DDL
├── docker/Dockerfile  # Python + JRE for the producer/consumer/dashboard images
├── docker-compose.yml # kafka + postgres + producer + consumer + dashboard
├── tests/unit/        # 10 tests (6 producer + 4 Spark transforms)
├── pyproject.toml
└── README.md
```

## Testing

```bash
make test                       # 10 tests, ~85% coverage on core modules, 60% gate
uv run pytest tests/unit/test_events.py -v
```

| Suite | Count | What it covers |
| --- | --: | --- |
| `test_events` | 6 | Catalog shape, event contract keys, event-type sampling, purchase/refund/page_view revenue invariants |
| `test_transforms` | 4 | Per-product aggregation, funnel counts, refund-spike detection above + below threshold |

The Spark tests start a local `local[2]` SparkSession on the fly. They're guarded by a Java-availability check — if no JRE is on PATH, the tests are skipped with a clear message. CI provisions JDK 17 explicitly so all 10 tests run.

The long-lived runners (`producer/runner.py`, `consumer/runner.py`) are excluded from coverage — they're loops that need real Kafka/Spark to exercise; the docker-compose smoke is what proves they work.

## Reliability touches

- **Bounded producer rate** — `1.0 / rate_per_second` sleep between events lets the producer stay civilised even under low-cardinality keys.
- **Exactly-once-ish** sink — Spark Structured Streaming uses checkpointing (`SPARK_CHECKPOINT_DIR`) so a consumer crash resumes from the last committed offset.
- **Anomaly table is append-only** — no upserts, no contention; the dashboard sees every spike that ever fired.
- **Healthcheck-gated startup** — Kafka and Postgres expose healthchecks so the consumer + dashboard never connect before the dependencies are ready.
- **KRaft, no ZK** — the broker comes up in ~5 seconds with no second-image dependency.
- **Tests are fast and Spark-aware** — pure transforms make the Spark tests deterministic; coverage stays above the gate even on machines without Java.

## Roadmap

- [ ] Kafka → Spark via Avro + Schema Registry (currently JSON keyed by `product_id`)
- [ ] Watermarking + late-event handling on the windows
- [ ] Multi-broker KRaft cluster (3 nodes) with replication factor 3
- [ ] OpenLineage events emitted from the consumer
- [ ] Replace the Streamlit polling dashboard with a server-sent-events stream

## License

MIT — see [LICENSE](LICENSE).

## Author

**Wassim Fayala** — Data Engineer apprenti @ La Forge (Paris)

[LinkedIn](https://www.linkedin.com/in/wassim-fayala/) · wassimfayala2@gmail.com
