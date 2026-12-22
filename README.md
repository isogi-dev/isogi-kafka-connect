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

## License

Licensed under the [Apache License 2.0](LICENSE).
