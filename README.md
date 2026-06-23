# File Change Streaming Pipeline

A real-time, event-driven data pipeline that monitors a text file for changes, derives line-level INSERT / UPDATE / DELETE semantics, streams events through Apache Kafka, and persists a full audit trail to a database — all with sub-5-second end-to-end latency.

---

## Architecture

```
Text File (sample_data/)
        │  filesystem events via watchdog
        ▼
FileWatcher          — debounced; compares file content against last snapshot
        │
        ▼
DiffEngine           — SequenceMatcher diff → ChangeEvent objects
        │
        ▼
KafkaEventProducer   — publishes to topic: file-change-events
        │              dead-letter queue on broker failure
        ▼
 ┌──────────────────────────────────────┐
 │  Consumer (choose one)               │
 │                                      │
 │  consumer_service.py  (dev)          │  ← plain kafka-python, no Spark
 │  spark_consumer.py    (prod)         │  ← PySpark Structured Streaming
 └──────────────────────────────────────┘
        │
        ▼
Database Sink        — idempotent writes keyed on event_id
   dev:  SQLite      (zero infrastructure)
   prod: Snowflake   (or Postgres via JDBC)
```

### Why line-level diffing?

A filesystem `modified` event tells you a file changed — not what changed. Text editors like Notepad rewrite the entire file on every save. `DiffEngine` uses `difflib.SequenceMatcher` (the same algorithm backing `git diff`) to compare the previous snapshot against the new content and recover INSERT / UPDATE / DELETE semantics at the line level.

---

## Fault Tolerance

| Layer | Mechanism |
|---|---|
| **Producer** | Failed Kafka sends spill to a local JSONL dead-letter queue; a background thread retries on a 30-second interval. |
| **Consumer** | Spark checkpointing (`spark.checkpoint_location`) resumes from the last committed offset after a restart. |
| **Database** | All sinks deduplicate on `event_id` (PRIMARY KEY / MERGE), so at-least-once delivery from Kafka never produces duplicate rows. |
| **Watcher** | Last-known file content is persisted to `snapshots/<file>.snapshot` so a watcher restart resumes diffing from the correct baseline. |

---

## Project Structure

```
config/
  config.yaml               All settings; supports FCSP_* environment variable overrides

src/
  watcher/
    file_watcher.py         Monitors a file via watchdog with debouncing
    diff_engine.py          Derives INSERT / UPDATE / DELETE events from line diffs
  models/
    event.py                ChangeEvent dataclass — the canonical pipeline record
  producer/
    kafka_producer.py       Publishes ChangeEvents to Kafka with dead-letter queue support
  consumer/
    spark_consumer.py       PySpark Structured Streaming consumer (production)
  db/
    db_sink.py              SQLite (dev) and Snowflake (prod) sinks; idempotent writes
    schema.sql              DDL for Snowflake, SQL Server, and Postgres
  utils/
    config_loader.py        YAML config loader with environment variable override support
    logger.py               Rotating file + console logger

watcher_service.py          Entrypoint: file watcher → Kafka
consumer_service.py         Entrypoint: Kafka → DB (lightweight, no Spark)
docker-compose.yml          Local Kafka + Zookeeper + Kafka UI
tests/                      Unit tests (diff engine, database sink)
sample_data/sample.txt      Sample file for local testing
```

---

## Getting Started

### Prerequisites

- Python 3.9+
- Docker (for local Kafka)
- Java 11+ (for PySpark, production path only)

### Installation

```bash
python -m venv .venv && source .venv/bin/activate

# Full install (includes PySpark and Snowflake connector — may take a few minutes)
pip install -r requirements.txt

# Minimal install for watcher + diff + SQLite path only
pip install PyYAML watchdog kafka-python pytest
```

### Start Local Kafka

```bash
docker compose up -d
```

Kafka UI is available at [http://localhost:8080](http://localhost:8080) for topic inspection.

---

## Running the Pipeline

### 1 — Quick smoke test (no Kafka or Spark required)

Validates the diff engine and SQLite sink end-to-end:

```bash
python3 -c "
from src.watcher.diff_engine import DiffEngine
from src.db.db_sink import SQLiteSink

engine = DiffEngine('sample.txt')
old_lines = open('sample_data/sample.txt').read().splitlines()
new_lines = old_lines.copy()
new_lines[0] = 'changed line'

events = engine.diff(old_lines, new_lines)
SQLiteSink('./db/file_change_events.db').write(events)
print(f'Wrote {len(events)} event(s) to SQLite.')
"
```

### 2 — Full pipeline (Kafka required)

```bash
# Terminal 1 — start the watcher (publishes events to Kafka)
python watcher_service.py

# Terminal 2 — start the consumer
# Development path (no Spark):
python consumer_service.py dev

# Production path (PySpark Structured Streaming):
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    src/consumer/spark_consumer.py dev

# Terminal 3 — trigger a change and watch events flow through
echo "order_id=1005,status=PENDING,amount=20.00" >> sample_data/sample.txt
```

---

## Configuration

All settings live in `config/config.yaml`. Any value can be overridden at runtime with an environment variable following the pattern `FCSP_<SECTION>_<KEY>`:

```bash
export FCSP_KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092
export FCSP_DATABASE_PROD_PASSWORD=supersecret
```

---

## Switching to Snowflake / Postgres (Production)

1. Edit `config/config.yaml` → `database.prod` with your connection details.
2. Set credentials via environment variables (e.g. `FCSP_DATABASE_PROD_PASSWORD`).
3. Run consumers with `prod` as the target argument:

```bash
python consumer_service.py prod

# or with Spark:
spark-submit ... src/consumer/spark_consumer.py prod
```

DDL for Snowflake, SQL Server, and Postgres is in `src/db/schema.sql`.

---

## Tests

```bash
pytest tests/ -v
```

---

## ChangeEvent Schema

Each event published to Kafka and persisted to the database has the following fields:

| Field | Type | Description |
|---|---|---|
| `event_id` | UUID string | Unique identifier; used for idempotent deduplication |
| `file_name` | string | Name of the monitored file |
| `event_type` | enum | `INSERT`, `UPDATE`, or `DELETE` |
| `old_value` | string \| null | Previous line content (`null` for INSERT) |
| `new_value` | string \| null | New line content (`null` for DELETE) |
| `line_number` | integer | 1-indexed position in the file at detection time |
| `event_timestamp` | ISO 8601 string | UTC timestamp of event generation |
