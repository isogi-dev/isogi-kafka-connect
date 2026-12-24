#!/usr/bin/env python3
"""
Portable end-to-end test for isogi-kafka-connect:

  kafka-console-producer
    -> Apache Kafka 4.x (KRaft single-node)
    -> Kafka Connect (shaded IsogiSinkConnector JAR)
    -> Isogi HTTP server (/v1/ingest)
    -> Postgres (online_features, engine_tile_state, offline_outbox)
    -> Outbox drainer -> DuckDB offline store
    -> Online queries (/v1/features/online)
    -> Training dataset build + Offline point-in-time ASOF LEFT JOIN (/v1/features/offline)
    -> Online vs Offline skew parity check
    -> Parquet materialization (isogi materialize)

Works on both macOS (Homebrew) and Linux (GitHub Actions / Apache Kafka tarball).
"""

import csv
import json
import os
import shutil
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
WORK_DIR = Path(os.environ.get("WORK_DIR", REPO_ROOT / "e2e" / "runtime")).resolve()
PLUGIN_DIR = WORK_DIR / "connect-plugins" / "isogi"
LOG_DIR = WORK_DIR / "logs"

ISOGI_BIN = Path(
    os.environ.get(
        "ISOGI_BIN",
        REPO_ROOT.parent / "feature_store" / "target" / "release" / "isogi",
    )
).resolve()
FEATURES_YAML = Path(
    os.environ.get(
        "FEATURES_YAML",
        REPO_ROOT.parent / "feature_store" / "features.yaml",
    )
).resolve()
CONNECTOR_JAR = Path(
    os.environ.get(
        "CONNECTOR_JAR",
        REPO_ROOT / "target" / "isogi-kafka-connect-0.1.0-alpha.jar",
    )
).resolve()


def detect_default(candidates, fallback):
    for candidate in candidates:
        if Path(candidate).exists():
            return str(candidate)
    return str(fallback)


DUCKDB_LIB_DIR = os.environ.get(
    "DUCKDB_LIB_DIR",
    detect_default(["/opt/homebrew/opt/duckdb/lib", "/usr/local/opt/duckdb/lib"], ""),
)
KAFKA_BIN = Path(
    os.environ.get(
        "KAFKA_BIN",
        detect_default(
            ["/opt/homebrew/opt/kafka/bin", "/usr/local/opt/kafka/bin"],
            "kafka/bin",
        ),
    )
)
JAVA_HOME = os.environ.get(
    "JAVA_HOME",
    detect_default(
        ["/opt/homebrew/opt/openjdk@17", "/usr/local/opt/openjdk@17"],
        "",
    ),
)

DEFAULT_DB_USER = os.environ.get("USER", "postgres")
DB_URL = os.environ.get(
    "DATABASE_URL", f"postgres://{DEFAULT_DB_USER}@localhost:5432/isogi_kafka_e2e"
)
RESET_DB = os.environ.get("RESET_DB", "1") not in ("0", "false", "FALSE", "no")

ISOGI_PORT = int(os.environ.get("ISOGI_PORT", "18080"))
CONNECT_PORT = int(os.environ.get("CONNECT_PORT", "18083"))
KAFKA_PORT = int(os.environ.get("KAFKA_PORT", "19092"))
CONTROLLER_PORT = int(os.environ.get("CONTROLLER_PORT", "19093"))

ISOGI_URL = f"http://127.0.0.1:{ISOGI_PORT}"
CONNECT_URL = f"http://127.0.0.1:{CONNECT_PORT}"
KAFKA_BOOTSTRAP = f"127.0.0.1:{KAFKA_PORT}"
CONTROLLER_ADDR = f"127.0.0.1:{CONTROLLER_PORT}"
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
FEATURE_VIEW = "user_transactions_1h"

DUCKDB_PATH = WORK_DIR / "offline.duckdb"
PARQUET_PATH = WORK_DIR / "offline_history.parquet"
TRAINING_LABELS_CSV = WORK_DIR / "training_labels.csv"
TRAINING_DATASET_CSV = WORK_DIR / "training_dataset.csv"
TRAINING_DATASET_JSON = WORK_DIR / "training_dataset.json"

OFFLINE_STORE = os.environ.get("OFFLINE_STORE", "duckdb").strip().lower()
CLICKHOUSE_URL = os.environ.get("CLICKHOUSE_URL", "")
CLICKHOUSE_DB = os.environ.get("CLICKHOUSE_DB", "isogi_e2e")
CLICKHOUSE_TABLE = os.environ.get("CLICKHOUSE_TABLE", "offline_feature_history")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")


def offline_store_args():
    if OFFLINE_STORE == "clickhouse":
        if not CLICKHOUSE_URL:
            raise ValueError("CLICKHOUSE_URL is required when OFFLINE_STORE=clickhouse")
        args = [
            "--offline-store",
            "clickhouse",
            "--clickhouse-url",
            CLICKHOUSE_URL,
            "--clickhouse-db",
            CLICKHOUSE_DB,
            "--clickhouse-table",
            CLICKHOUSE_TABLE,
        ]
        if CLICKHOUSE_USER:
            args.extend(["--clickhouse-user", CLICKHOUSE_USER])
        if CLICKHOUSE_PASSWORD:
            args.extend(["--clickhouse-password", CLICKHOUSE_PASSWORD])
        return args
    if OFFLINE_STORE == "duckdb":
        return ["--offline-store", "duckdb", "--duckdb-path", str(DUCKDB_PATH)]
    raise ValueError(f"Unsupported OFFLINE_STORE '{OFFLINE_STORE}' (expected duckdb or clickhouse)")


def kafka_tool(name: str) -> str:
    """Resolve Kafka CLI name across Homebrew (no .sh) and Apache tarball (.sh)."""
    plain = KAFKA_BIN / name
    if plain.exists():
        return str(plain)
    sh_path = KAFKA_BIN / f"{name}.sh"
    if sh_path.exists():
        return str(sh_path)
    raise FileNotFoundError(f"Kafka tool '{name}' not found under {KAFKA_BIN}")


def ts_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def run(cmd, env=None, input_text=None, check=True):
    res = subprocess.run(
        cmd,
        env=env,
        input=input_text,
        text=True,
        capture_output=True,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"Command failed ({res.returncode}): {' '.join(map(str, cmd))}\n"
            f"STDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res


def psql_exec(db_url: str, sql: str):
    parsed = urllib.parse.urlparse(db_url)
    host = parsed.hostname or "localhost"
    port = str(parsed.port or 5432)
    user = urllib.parse.unquote(parsed.username) if parsed.username else DEFAULT_DB_USER
    db_name = parsed.path.lstrip("/") or "postgres"

    env = os.environ.copy()
    if parsed.password is not None:
        env["PGPASSWORD"] = urllib.parse.unquote(parsed.password)

    return run(
        ["psql", "-h", host, "-p", port, "-U", user, "-d", db_name, "-v", "ON_ERROR_STOP=1", "-c", sql],
        env=env,
    )


def replace_db_name(db_url: str, new_db: str) -> str:
    parsed = urllib.parse.urlparse(db_url)
    return urllib.parse.urlunparse(parsed._replace(path=f"/{new_db}"))


def db_name_from_url(db_url: str) -> str:
    parsed = urllib.parse.urlparse(db_url)
    return parsed.path.lstrip("/") or "postgres"


def wait_for_port(host: str, port: int, timeout: float = 60.0, label: str = "service"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex((host, port)) == 0:
                return
        time.sleep(0.3)
    raise TimeoutError(f"Timed out waiting for {label} on {host}:{port}")


def http_json(method: str, url: str, body=None, timeout: float = 10.0):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def wait_for_http(url: str, timeout: float = 60.0, predicate=None, label: str = "HTTP"):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            _, data = http_json("GET", url, timeout=2.0)
            if predicate is None or predicate(data):
                return data
            last_err = f"predicate false: {data}"
        except Exception as err:
            last_err = str(err)
        time.sleep(0.4)
    raise TimeoutError(f"Timed out waiting for {label} ({url}): {last_err}")


def stop_proc(proc: subprocess.Popen, name: str):
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=5)
        except Exception:
            pass
    print(f"  stopped {name}")


def verify_prerequisites():
    for label, path in [
        ("ISOGI_BIN", ISOGI_BIN),
        ("FEATURES_YAML", FEATURES_YAML),
        ("CONNECTOR_JAR", CONNECTOR_JAR),
    ]:
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")
    for tool in ("kafka-storage", "kafka-server-start", "kafka-topics", "connect-standalone", "kafka-console-producer"):
        kafka_tool(tool)


def verify_parquet(parquet_path: Path, expected_rows: int):
    raw = parquet_path.read_bytes()
    assert len(raw) > 8 and raw[:4] == b"PAR1" and raw[-4:] == b"PAR1", (
        f"Invalid Parquet file at {parquet_path} (size={len(raw)})"
    )
    if shutil.which("duckdb"):
        dump = run(
            [
                "duckdb",
                "-c",
                f"SELECT entity_key, event_ts_ms, features_json FROM read_parquet('{parquet_path}') ORDER BY event_ts_ms;",
            ]
        ).stdout.strip()
        print(dump)
        cnt = int(
            run(
                ["duckdb", "-csv", "-noheader", "-c", f"SELECT COUNT(*) FROM read_parquet('{parquet_path}');"]
            ).stdout.strip()
        )
        assert cnt == expected_rows, f"Expected {expected_rows} parquet rows, got {cnt}"
    else:
        print(f"  Parquet magic bytes verified (size={len(raw)} bytes; duckdb CLI not on PATH)")


def main():
    verify_prerequisites()

    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    PLUGIN_DIR.mkdir(parents=True)
    LOG_DIR.mkdir(parents=True)
    kraft_dir = WORK_DIR / "kraft-data"
    kraft_dir.mkdir(parents=True)

    shutil.copy2(CONNECTOR_JAR, PLUGIN_DIR / CONNECTOR_JAR.name)

    java_env = os.environ.copy()
    if JAVA_HOME:
        java_env["JAVA_HOME"] = JAVA_HOME
        java_env["PATH"] = f"{JAVA_HOME}/bin:{java_env.get('PATH', '')}"

    isogi_env = os.environ.copy()
    if DUCKDB_LIB_DIR:
        isogi_env["DUCKDB_LIB_DIR"] = DUCKDB_LIB_DIR
        isogi_env["LD_LIBRARY_PATH"] = f"{DUCKDB_LIB_DIR}:{isogi_env.get('LD_LIBRARY_PATH', '')}".rstrip(":")
        isogi_env["DYLD_LIBRARY_PATH"] = f"{DUCKDB_LIB_DIR}:{isogi_env.get('DYLD_LIBRARY_PATH', '')}".rstrip(":")

    server_props = WORK_DIR / "server.properties"
    server_props.write_text(
        f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={CONTROLLER_ADDR}
listeners=PLAINTEXT://{KAFKA_BOOTSTRAP},CONTROLLER://{CONTROLLER_ADDR}
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://{KAFKA_BOOTSTRAP}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs={kraft_dir}
auto.create.topics.enable=false
"""
    )

    connect_props = WORK_DIR / "connect-standalone.properties"
    connect_props.write_text(
        f"""bootstrap.servers={KAFKA_BOOTSTRAP}
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
offset.storage.file.filename={WORK_DIR / 'connect.offsets'}
offset.flush.interval.ms=500
plugin.path={WORK_DIR / 'connect-plugins'}
listeners=http://127.0.0.1:{CONNECT_PORT}
consumer.auto.offset.reset=earliest
"""
    )

    sink_props = WORK_DIR / "isogi-sink.properties"
    sink_props.write_text(
        f"""name=isogi-transactions-sink
connector.class=dev.isogi.connect.IsogiSinkConnector
tasks.max=1
topics={TOPIC}
isogi.url={ISOGI_URL}
isogi.feature.view={FEATURE_VIEW}
entity.key.field=user_id
timestamp.field=timestamp
value.fields=amount
batch.size=4
max.retries=3
retry.backoff.ms=100
http.timeout.ms=10000
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
"""
    )

    procs = {}
    log_files = []

    try:
        print("1) Preparing Postgres database & applying features.yaml...")
        if RESET_DB:
            db_name = db_name_from_url(DB_URL)
            admin_url = replace_db_name(DB_URL, "postgres")
            psql_exec(admin_url, f"DROP DATABASE IF EXISTS {db_name};")
            psql_exec(admin_url, f"CREATE DATABASE {db_name};")
        apply_res = run(
            [str(ISOGI_BIN), "apply", "--config", str(FEATURES_YAML), "--database-url", DB_URL],
            env=isogi_env,
        )
        print("  " + apply_res.stdout.strip())

        print("2) Formatting Kafka KRaft storage...")
        cluster_id = run([kafka_tool("kafka-storage"), "random-uuid"], env=java_env).stdout.strip()
        run(
            [
                kafka_tool("kafka-storage"),
                "format",
                "--standalone",
                "-t",
                cluster_id,
                "-c",
                str(server_props),
            ],
            env=java_env,
        )
        print(f"  cluster_id={cluster_id}")

        print(f"3) Starting Isogi server (offline_store={OFFLINE_STORE})...")
        isogi_log = open(LOG_DIR / "isogi.log", "w")
        log_files.append(isogi_log)
        procs["isogi"] = subprocess.Popen(
            [
                str(ISOGI_BIN),
                "serve",
                "--config",
                str(FEATURES_YAML),
                "--database-url",
                DB_URL,
                *offline_store_args(),
                "--bind",
                f"127.0.0.1:{ISOGI_PORT}",
            ],
            env=isogi_env,
            stdout=isogi_log,
            stderr=subprocess.STDOUT,
        )
        health0 = wait_for_http(f"{ISOGI_URL}/health", label="Isogi")
        assert health0.get("offline_store") == OFFLINE_STORE, f"unexpected offline_store: {health0}"
        print(f"  Isogi ready: {json.dumps(health0)}")

        print("4) Starting Apache Kafka (KRaft)...")
        kafka_log = open(LOG_DIR / "kafka.log", "w")
        log_files.append(kafka_log)
        procs["kafka"] = subprocess.Popen(
            [kafka_tool("kafka-server-start"), str(server_props)],
            env=java_env,
            stdout=kafka_log,
            stderr=subprocess.STDOUT,
        )
        wait_for_port("127.0.0.1", KAFKA_PORT, timeout=60, label="Kafka broker")
        run(
            [
                kafka_tool("kafka-topics"),
                "--bootstrap-server",
                KAFKA_BOOTSTRAP,
                "--create",
                "--topic",
                TOPIC,
                "--partitions",
                "1",
                "--replication-factor",
                "1",
            ],
            env=java_env,
        )
        print(f"  Kafka ready & topic '{TOPIC}' created")

        print("5) Starting Kafka Connect with IsogiSinkConnector JAR...")
        connect_log = open(LOG_DIR / "connect.log", "w")
        log_files.append(connect_log)
        procs["connect"] = subprocess.Popen(
            [
                kafka_tool("connect-standalone"),
                str(connect_props),
                str(sink_props),
            ],
            env=java_env,
            stdout=connect_log,
            stderr=subprocess.STDOUT,
        )
        status = wait_for_http(
            f"{CONNECT_URL}/connectors/isogi-transactions-sink/status",
            timeout=90,
            predicate=lambda d: (
                d.get("connector", {}).get("state") == "RUNNING"
                and len(d.get("tasks", [])) >= 1
                and d["tasks"][0].get("state") == "RUNNING"
            ),
            label="Kafka Connect connector",
        )
        print(f"  Connector status: {json.dumps(status)}")

        print("6) Producing 8 transaction events (+ 1 tombstone) to Kafka topic...")
        events = [
            ("user_alice", "2026-12-22T10:00:00Z", 100.0, "merchant_a"),
            ("user_bob", "2026-12-22T10:05:00Z", 40.5, "merchant_b"),
            ("user_alice", "2026-12-22T10:15:00Z", 50.0, "merchant_a"),
            ("user_carol", "2026-12-22T10:20:00Z", 999.0, "merchant_lux"),
            ("user_bob", "2026-12-22T10:30:00Z", 59.5, "merchant_c"),
            ("user_alice", "2026-12-22T10:45:00Z", 200.0, "merchant_d"),
            ("user_bob", "2026-12-22T10:50:00Z", 500.0, "merchant_e"),
            # 11:10 - 1h = 10:10 -> evicts user_alice's 10:00 (100.0) tile.
            ("user_alice", "2026-12-22T11:10:00Z", 25.0, "merchant_a"),
        ]
        lines = []
        for user_id, iso_ts, amount, merchant in events:
            payload = {
                "user_id": user_id,
                "timestamp": iso_ts,
                "amount": amount,
                "merchant": merchant,
                "currency": "USD",
            }
            lines.append(f"{user_id}|{json.dumps(payload)}")
        lines.append("user_tombstone|<NULL>")
        producer_input = "\n".join(lines) + "\n"

        run(
            [
                kafka_tool("kafka-console-producer"),
                "--bootstrap-server",
                KAFKA_BOOTSTRAP,
                "--topic",
                TOPIC,
                "--property",
                "parse.key=true",
                "--property",
                "key.separator=|",
                "--property",
                "parse.null=true",
                "--property",
                "null.marker=<NULL>",
            ],
            env=java_env,
            input_text=producer_input,
        )
        print(f"  Produced {len(events)} JSON events + 1 tombstone to '{TOPIC}'")

        print("7) Waiting for Kafka Connect -> Isogi -> Postgres -> DuckDB outbox drain...")
        expected_online = {
            "user_alice": (ts_ms("2026-12-22T11:10:00Z"), 3.0, 275.0),
            "user_bob": (ts_ms("2026-12-22T10:50:00Z"), 3.0, 600.0),
            "user_carol": (ts_ms("2026-12-22T10:20:00Z"), 1.0, 999.0),
        }
        deadline = time.time() + 60
        while time.time() < deadline:
            _, on_resp = http_json(
                "POST",
                f"{ISOGI_URL}/v1/features/online",
                {
                    "feature_view": FEATURE_VIEW,
                    "entity_keys": ["user_alice", "user_bob", "user_carol", "user_unknown"],
                },
            )
            _, health = http_json("GET", f"{ISOGI_URL}/health")
            by_key = {r["entity_key"]: r for r in on_resp["results"]}
            all_arrived = all(
                by_key.get(k, {}).get("event_ts_ms") == exp[0]
                for k, exp in expected_online.items()
            )
            if all_arrived and health["offline_outbox_pending"] == 0:
                break
            time.sleep(0.4)
        else:
            raise TimeoutError(
                f"Timed out waiting for ingestion/drain. Last online={on_resp}, health={health}"
            )
        print(f"  Health after drain: {json.dumps(health)}")

        print("\n8) Verifying Postgres tables directly via psql...")
        if shutil.which("psql"):
            pg_summary = psql_exec(
                DB_URL,
                "SELECT 'feature_registry' AS tbl, COUNT(*) FROM feature_registry "
                "UNION ALL SELECT 'online_features', COUNT(*) FROM online_features "
                "UNION ALL SELECT 'engine_tile_state', COUNT(*) FROM engine_tile_state "
                "UNION ALL SELECT 'offline_outbox', COUNT(*) FROM offline_outbox;",
            ).stdout.strip()
            print(pg_summary)
            pg_counts_csv = psql_exec(
                DB_URL,
                "SELECT (SELECT COUNT(*) FROM feature_registry), "
                "(SELECT COUNT(*) FROM online_features), "
                "(SELECT COUNT(*) FROM engine_tile_state), "
                "(SELECT COUNT(*) FROM offline_outbox);",
            ).stdout
            assert "1 | 3 | 3 | 0" in " ".join(pg_counts_csv.split()), (
                f"Unexpected Postgres row counts:\n{pg_counts_csv}"
            )
            pg_rows = psql_exec(
                DB_URL,
                "SELECT entity_key, event_ts_ms, features FROM online_features ORDER BY entity_key;",
            ).stdout.strip()
            print(pg_rows)
        else:
            print("  psql not found on PATH; skipping direct SQL check")

        print("\n9) Verifying ONLINE feature queries (POST /v1/features/online)...")
        _, online_resp = http_json(
            "POST",
            f"{ISOGI_URL}/v1/features/online",
            {
                "feature_view": FEATURE_VIEW,
                "entity_keys": ["user_alice", "user_bob", "user_carol", "user_unknown"],
            },
        )
        online_by_key = {r["entity_key"]: r for r in online_resp["results"]}
        for key, (exp_ts, exp_cnt, exp_sum) in expected_online.items():
            row = online_by_key[key]
            assert row["event_ts_ms"] == exp_ts, f"online ts mismatch {key}: {row}"
            assert row["features"]["txn_count_1h"] == exp_cnt, f"online count mismatch {key}: {row}"
            assert row["features"]["txn_sum_1h"] == exp_sum, f"online sum mismatch {key}: {row}"
            print(f"  ONLINE OK: {key:12s} ts={exp_ts} count={exp_cnt} sum={exp_sum}")
        unk = online_by_key["user_unknown"]
        assert unk["event_ts_ms"] is None
        assert unk["features"]["txn_count_1h"] is None
        assert unk["features"]["txn_sum_1h"] is None
        print("  ONLINE OK: user_unknown ts=None count=None sum=None")

        print("\n10) Building labeled training dataset & querying OFFLINE (point-in-time ASOF LEFT JOIN)...")
        training_labels = [
            ("user_alice", "2026-12-22T10:02:00Z", 0, ts_ms("2026-12-22T10:00:00Z"), 1.0, 100.0),
            ("user_alice", "2026-12-22T10:20:00Z", 0, ts_ms("2026-12-22T10:15:00Z"), 2.0, 150.0),
            ("user_alice", "2026-12-22T11:00:00Z", 1, ts_ms("2026-12-22T10:45:00Z"), 3.0, 350.0),
            ("user_alice", "2026-12-22T11:15:00Z", 0, ts_ms("2026-12-22T11:10:00Z"), 3.0, 275.0),
            ("user_bob", "2026-12-22T10:04:00Z", 0, None, None, None),
            ("user_bob", "2026-12-22T10:35:00Z", 0, ts_ms("2026-12-22T10:30:00Z"), 2.0, 100.0),
            ("user_bob", "2026-12-22T10:55:00Z", 1, ts_ms("2026-12-22T10:50:00Z"), 3.0, 600.0),
            ("user_carol", "2026-12-22T10:20:00Z", 1, ts_ms("2026-12-22T10:20:00Z"), 1.0, 999.0),
            ("user_unknown", "2026-12-22T11:00:00Z", 0, None, None, None),
        ]

        with open(TRAINING_LABELS_CSV, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["user_id", "label_ts", "is_fraud"])
            for user_id, label_ts, is_fraud, *_ in training_labels:
                w.writerow([user_id, label_ts, is_fraud])

        offline_rows_payload = [
            {"entity_key": u, "timestamp": ts} for u, ts, *_ in training_labels
        ]
        _, offline_resp = http_json(
            "POST",
            f"{ISOGI_URL}/v1/features/offline",
            {"feature_view": FEATURE_VIEW, "rows": offline_rows_payload},
        )
        assert len(offline_resp["results"]) == len(training_labels)

        enriched = []
        for (user_id, label_ts, is_fraud, exp_ts, exp_cnt, exp_sum), got in zip(
            training_labels, offline_resp["results"]
        ):
            assert got["entity_key"] == user_id
            assert got["request_ts_ms"] == ts_ms(label_ts)
            assert got["feature_ts_ms"] == exp_ts, f"offline ts mismatch {user_id}@{label_ts}: {got}"
            assert got["features"]["txn_count_1h"] == exp_cnt, f"offline count mismatch {user_id}@{label_ts}: {got}"
            assert got["features"]["txn_sum_1h"] == exp_sum, f"offline sum mismatch {user_id}@{label_ts}: {got}"
            record = {
                "user_id": user_id,
                "label_ts": label_ts,
                "is_fraud": is_fraud,
                "feature_ts_ms": got["feature_ts_ms"],
                "txn_count_1h": got["features"]["txn_count_1h"],
                "txn_sum_1h": got["features"]["txn_sum_1h"],
            }
            enriched.append(record)
            print(
                f"  OFFLINE OK: {user_id:12s} @ {label_ts} label={is_fraud} "
                f"-> feat_ts={got['feature_ts_ms']} count={got['features']['txn_count_1h']} "
                f"sum={got['features']['txn_sum_1h']}"
            )

        with open(TRAINING_DATASET_CSV, "w", newline="") as f:
            w = csv.DictWriter(
                f,
                fieldnames=[
                    "user_id",
                    "label_ts",
                    "is_fraud",
                    "feature_ts_ms",
                    "txn_count_1h",
                    "txn_sum_1h",
                ],
            )
            w.writeheader()
            w.writerows(enriched)
        TRAINING_DATASET_JSON.write_text(json.dumps(enriched, indent=2) + "\n")

        print("\n11) Checking Online vs Offline parity (zero training/serving skew)...")
        latest_offline = {
            "user_alice": enriched[3],
            "user_bob": enriched[6],
            "user_carol": enriched[7],
            "user_unknown": enriched[8],
        }
        for key, off_row in latest_offline.items():
            on_row = online_by_key[key]
            assert on_row["event_ts_ms"] == off_row["feature_ts_ms"]
            assert on_row["features"]["txn_count_1h"] == off_row["txn_count_1h"]
            assert on_row["features"]["txn_sum_1h"] == off_row["txn_sum_1h"]
            print(
                f"  PARITY OK: {key:12s} online==offline "
                f"(ts={on_row['event_ts_ms']}, count={on_row['features']['txn_count_1h']}, "
                f"sum={on_row['features']['txn_sum_1h']})"
            )

        print(f"\n12) Stopping Isogi & materializing {OFFLINE_STORE} offline history to Parquet...")
        stop_proc(procs.pop("isogi"), "isogi")
        mat_res = run(
            [
                str(ISOGI_BIN),
                "materialize",
                *offline_store_args(),
                "--output",
                str(PARQUET_PATH),
                "--feature-view",
                FEATURE_VIEW,
            ],
            env=isogi_env,
        )
        print("  " + mat_res.stdout.strip())
        assert f"exported {len(events)} rows" in mat_res.stdout, (
            f"unexpected materialize output: {mat_res.stdout}"
        )
        verify_parquet(PARQUET_PATH, len(events))

        print("\nALL END-TO-END CHECKS PASSED!")
        print(f"  Training labels:  {TRAINING_LABELS_CSV}")
        print(f"  Training dataset: {TRAINING_DATASET_CSV}")
        print(f"  Parquet export:   {PARQUET_PATH}")
        print(f"  Logs:             {LOG_DIR}")

    finally:
        print("\nCleaning up background processes...")
        for name in ("connect", "kafka", "isogi"):
            if name in procs:
                stop_proc(procs[name], name)
        for fh in log_files:
            fh.close()


if __name__ == "__main__":
    main()
