# isogi-kafka-connect

[![CI](https://github.com/isogi-dev/isogi-kafka-connect/actions/workflows/ci.yml/badge.svg)](https://github.com/isogi-dev/isogi-kafka-connect/actions/workflows/ci.yml)
![Status](https://img.shields.io/badge/status-v0.1.0--alpha-orange)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

Kafka and Redpanda ingestion connectors for [Isogi](https://github.com/isogi-dev/isogi) — the fast, single-binary streaming feature store in Rust.

Includes two ways to stream topics into `POST /v1/ingest`:
1. **Kafka Connect Sink Plugin** (`dev.isogi.connect.IsogiSinkConnector`) — drop-in shaded JAR for existing Kafka Connect / Debezium clusters.
2. **Redpanda Connect (Benthos) Pipeline** — zero-JVM YAML config in [redpanda-connect/pipeline.yaml](redpanda-connect/pipeline.yaml).

## Option 1: Kafka Connect Sink Plugin (Java 17)

### Build the shaded plugin JAR

```bash
mvn -B package
```

Copy `target/isogi-kafka-connect-0.1.0-alpha.jar` into your Kafka Connect worker's `plugin.path` and restart the worker.

### Register the connector

```bash
curl -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d @examples/connector-config.json
```

### Configuration Reference

| Key | Required | Default | Description |
|---|---:|---|---|
| `isogi.url` | Yes | — | Base URL of Isogi (e.g. `http://localhost:8080`) |
| `isogi.feature.view` | No | `""` | Target `feature_view` (optional when Isogi serves a single view) |
| `entity.key.field` | No | `entity_key` | Field in record value; falls back to Kafka record key if absent |
| `timestamp.field` | No | `timestamp` | RFC3339 string or epoch-ms field; falls back to Kafka record timestamp |
| `value.fields` | No | `""` | Optional CSV allowlist of numeric fields to forward (empty = all numeric) |
| `batch.size` | No | `500` | Max events per `POST /v1/ingest` HTTP batch |
| `max.retries` | No | `3` | Retries on transient `5xx` / `429` / network errors before `RetriableException` |
| `retry.backoff.ms` | No | `250` | Initial exponential backoff between retries |
| `http.timeout.ms` | No | `10000` | Connect and request timeout in ms |

### Record Support & Failure Handling
- Supports Kafka Connect **`Struct`**, schemaless **`Map`**, raw **JSON `String`**, and **JSON `byte[]`**.
- Tombstone (`null` value) records are skipped cleanly.
- Non-finite numbers (`NaN`, `Infinity`) and malformed records trigger `DataException`, routed to Kafka Connect's `ErrantRecordReporter` / DLQ when configured (`errors.tolerance=all`).
- Transient `5xx`/`429`/IO errors retry with exponential backoff and then throw `RetriableException` so offsets are not committed. Non-retriable `4xx` errors throw `ConnectException`.

## Option 2: Redpanda Connect (zero-JVM)

Edit broker/topic/view mapping in [redpanda-connect/pipeline.yaml](redpanda-connect/pipeline.yaml) and run:

```bash
rpk connect run redpanda-connect/pipeline.yaml
```

## Development

```bash
mvn -B verify
```

### End-to-End Test (Kafka -> Kafka Connect -> Isogi -> Postgres -> DuckDB -> Parquet)

[e2e/run_e2e.py](e2e/run_e2e.py) runs a full local pipeline with real Apache Kafka 4.x (KRaft), Kafka Connect loading the shaded plugin JAR, Isogi, Postgres 16, and DuckDB:

1. Applies `features.yaml` and starts Isogi, Kafka, and Kafka Connect (`batch.size=4`).
2. Produces 8 transaction events + 1 tombstone to topic `transactions`.
3. Verifies Postgres tables (`feature_registry`, `online_features`, `engine_tile_state`, drained `offline_outbox`).
4. Queries `POST /v1/features/online` (including 1h sliding-window eviction and unseen entity).
5. Builds a 9-row labeled training dataset via `POST /v1/features/offline` (`ASOF LEFT JOIN`) and asserts zero future leakage plus online/offline parity.
6. Exports offline history to Parquet via `isogi materialize`.

Run locally (macOS with Homebrew `kafka`, `openjdk@17`, `postgresql@16`, `duckdb`, and sibling `../feature_store` release binary):

```bash
mvn -B -DskipTests package
python3 e2e/run_e2e.py
```

Override paths or ports via environment variables (`ISOGI_BIN`, `FEATURES_YAML`, `CONNECTOR_JAR`, `KAFKA_BIN`, `JAVA_HOME`, `DUCKDB_LIB_DIR`, `DATABASE_URL`, `RESET_DB`, `WORK_DIR`).

### CI & Daily Runs

- **[.github/workflows/ci.yml](.github/workflows/ci.yml)** — Fast unit/build check (`mvn -B verify`) on every push and pull request.
- **[.github/workflows/e2e.yml](.github/workflows/e2e.yml)** — Full end-to-end test against `isogi-dev/isogi` covering **both DuckDB and ClickHouse offline stores** (`OFFLINE_STORE=duckdb|clickhouse`), running:
  - **Daily** at `04:17 UTC` (catches upstream Isogi regressions automatically)
  - **On demand** via `workflow_dispatch` (accepts an `isogi_ref` branch/tag/SHA input)
  - **On `main` pushes** touching `src/**`, `pom.xml`, `e2e/**`, or `.github/workflows/e2e.yml`
  - Uploads `training_dataset.csv`, `offline_history.parquet`, and service logs as artifacts for 7 days.

## License

Licensed under the [Apache License 2.0](LICENSE).
