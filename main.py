"""Real-time IoT ingestion pipeline with schema drift handling (single-file version).

Run demo:    python main.py
With Kafka:  python main.py --source kafka     (and python producer.py in another terminal)
Tests:       python -m unittest test_pipeline -v
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator
from typing import Protocol
import argparse
import json
import logging
import math
import queue
import random
import re
import sqlite3
import threading
import time

# ======================================================================
# CONFIG
# ======================================================================
# Firmware updates rename fields; map every known variant to the canonical name.
ALIASES = {
    "id": "device_id", "deviceid": "device_id", "dev_id": "device_id",
    "ts": "timestamp", "time": "timestamp",
    "temp": "temperature_c", "temperature": "temperature_c", "temp_c": "temperature_c",
    "hum": "humidity_pct", "humidity": "humidity_pct",
}
# Keys that carry Fahrenheit values and must be converted to Celsius.
FAHRENHEIT_KEYS = {"temp_f", "temperature_f"}

# Data-quality ranges (min, max) per canonical field.
RANGES = {"temperature_c": (-80.0, 150.0), "humidity_pct": (0.0, 100.0)}

# Enrichment
REGIONS = {"A": "eu-west", "B": "us-east", "C": "ap-south"}  # by device-id prefix
ANOMALY_TEMP_C = 60.0

# Initial (v1) schema: (name, type, required)
INITIAL_SCHEMA = [
    ("device_id", "string", True),
    ("timestamp", "timestamp", True),
    ("temperature_c", "float", True),
    ("humidity_pct", "float", False),
]

ENRICHMENT_COLUMNS = {
    "ingested_at": "TEXT", "schema_version": "INTEGER", "temperature_f": "REAL",
    "is_anomaly": "INTEGER", "region": "TEXT", "extras": "TEXT",
}

# ======================================================================
# SCHEMA
# ======================================================================
WIDENING = {("int", "float")}  # allowed type promotions


class IncompatibleSchemaError(Exception):
    pass


@dataclass
class FieldSpec:
    name: str
    type: str
    required: bool = False


@dataclass
class SchemaVersion:
    version: int
    fields: dict[str, FieldSpec] = field(default_factory=dict)


class SchemaRegistry:
    """In-process registry. Every version is kept so old data stays interpretable."""

    def __init__(self, initial_fields: list[FieldSpec], compatibility: str = "BACKWARD"):
        if compatibility not in {"BACKWARD", "FORWARD", "FULL", "NONE"}:
            raise ValueError(f"unknown compatibility mode {compatibility}")
        self.compatibility = compatibility
        self._versions: list[SchemaVersion] = []
        self._lock = threading.RLock()
        self._versions.append(SchemaVersion(1, {f.name: f for f in initial_fields}))

    @property
    def latest(self) -> SchemaVersion:
        return self._versions[-1]

    @property
    def versions(self) -> list[SchemaVersion]:
        return list(self._versions)

    def check(self, old: SchemaVersion, new_fields: dict[str, FieldSpec]) -> list[str]:
        """Return the list of compatibility violations (empty list = compatible)."""
        if self.compatibility == "NONE":
            return []
        problems = []
        for name, new in new_fields.items():
            if name in old.fields:
                o = old.fields[name]
                if o.type != new.type and (o.type, new.type) not in WIDENING:
                    problems.append(f"type of '{name}' changed {o.type}->{new.type}")
            elif self.compatibility in {"BACKWARD", "FULL"} and new.required:
                problems.append(f"added required field '{name}' (breaks BACKWARD)")
        if self.compatibility in {"FORWARD", "FULL"}:
            for name, o in old.fields.items():
                if name not in new_fields and o.required:
                    problems.append(f"removed required field '{name}' (breaks FORWARD)")
        return problems

    def register(self, fields: dict[str, FieldSpec]) -> SchemaVersion:
        with self._lock:
            problems = self.check(self.latest, fields)
            if problems:
                raise IncompatibleSchemaError("; ".join(problems))
            version = SchemaVersion(self.latest.version + 1, dict(fields))
            self._versions.append(version)
            return version

    def evolve(self, new_field_types: dict[str, str]) -> SchemaVersion:
        """Auto-evolve: add newly observed fields as OPTIONAL (always backward compatible)."""
        with self._lock:
            fields = dict(self.latest.fields)
            for name, typ in new_field_types.items():
                fields.setdefault(name, FieldSpec(name, typ, required=False))
            return self.register(fields)

# ======================================================================
# TRANSFORM
# ======================================================================
class CastError(ValueError):
    pass


def normalize_key(key: str) -> str:
    return re.sub(r"[^0-9a-z]+", "_", str(key).strip().lower()).strip("_")


def normalize(raw: dict) -> tuple[dict, dict]:
    """Canonicalise field names (aliases) and units. Returns (record, renamed_map)."""
    record, renamed = {}, {}
    for key, value in raw.items():
        nk = normalize_key(key)
        if nk in FAHRENHEIT_KEYS:
            try:
                value = round((float(value) - 32) * 5 / 9, 2)
            except (TypeError, ValueError):
                pass  # leave as-is; casting will reject it later
            nk = "temperature_c"
        else:
            nk = ALIASES.get(nk, nk)
        if nk != key:
            renamed[key] = nk
        record.setdefault(nk, value)
    return record, renamed


def infer_type(value) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    return "string"


def cast_value(value, typ: str):
    if value is None:
        return None
    try:
        if typ == "float":
            if isinstance(value, bool):
                raise CastError("bool is not a float")
            f = float(re.sub(r"[%°CcFf\s]", "", value)) if isinstance(value, str) else float(value)
            if not math.isfinite(f):
                raise CastError("non-finite float")
            return f
        if typ == "int":
            f = float(value)
            if f != int(f):
                raise CastError("not integral")
            return int(f)
        if typ == "bool":
            if isinstance(value, str):
                if value.lower() in {"true", "1"}:
                    return True
                if value.lower() in {"false", "0"}:
                    return False
                raise CastError("bad bool")
            return bool(value)
        if typ == "timestamp":
            return _to_iso(value)
        return str(value)
    except (TypeError, ValueError) as exc:
        raise CastError(f"cannot cast {value!r} to {typ}: {exc}") from exc


def _to_iso(value) -> str:
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
    seconds = value / 1000 if value > 1e11 else value  # epoch ms vs s
    return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()


@dataclass
class DriftReport:
    new_fields: dict[str, str] = field(default_factory=dict)
    missing_fields: list[str] = field(default_factory=list)
    type_changes: dict[str, tuple[str, str]] = field(default_factory=dict)
    renamed: dict[str, str] = field(default_factory=dict)

    @property
    def has_drift(self) -> bool:
        return bool(self.new_fields or self.type_changes or self.renamed or self.missing_fields)

    def describe(self) -> dict:
        return {k: v for k, v in {
            "new_fields": self.new_fields, "missing_fields": self.missing_fields,
            "type_changes": self.type_changes, "renamed": self.renamed}.items() if v}


def detect_drift(record: dict, renamed: dict, schema: SchemaVersion) -> DriftReport:
    report = DriftReport(renamed=renamed)
    for key, value in record.items():
        if key not in schema.fields and value is not None:
            report.new_fields[key] = infer_type(value)
    for name, spec in schema.fields.items():
        value = record.get(name)
        if value is None:
            if name not in record:
                report.missing_fields.append(name)
            continue
        seen = infer_type(value)
        if spec.type not in {"timestamp", seen} and not (spec.type == "float" and seen == "int"):
            report.type_changes[name] = (spec.type, seen)
    return report


def validate_and_cast(record: dict, schema: SchemaVersion) -> tuple[dict, list[str], list[str]]:
    """Cast to schema types. Returns (row, fatal_errors, warnings)."""
    row, errors, warnings = {}, [], []
    for name, spec in schema.fields.items():
        value = record.get(name)
        if value is None:
            if spec.required:
                errors.append(f"missing required field '{name}'")
            row[name] = None
            continue
        try:
            value = cast_value(value, spec.type)
        except CastError as exc:
            (errors if spec.required else warnings).append(str(exc))
            row[name] = None
            continue
        if name in RANGES and not (RANGES[name][0] <= value <= RANGES[name][1]):
            msg = f"'{name}'={value} outside {RANGES[name]}"
            (errors if spec.required else warnings).append(msg)
            value = None
        row[name] = value
    return row, errors, warnings


def enrich(row: dict, schema_version: int, extras: dict) -> dict:
    import json
    out = dict(row)
    temp_c = row.get("temperature_c")
    out["temperature_f"] = round(temp_c * 9 / 5 + 32, 2) if temp_c is not None else None
    out["is_anomaly"] = int(temp_c is not None and temp_c >= ANOMALY_TEMP_C)
    out["region"] = REGIONS.get(str(row.get("device_id", ""))[:1], "unknown")
    out["ingested_at"] = datetime.now(timezone.utc).isoformat()
    out["schema_version"] = schema_version
    out["extras"] = json.dumps(extras, sort_keys=True) if extras else None
    return out

# ======================================================================
# MONITOR
# ======================================================================
monitor_log = logging.getLogger("monitor")


class Monitor:
    def __init__(self, alerts_path: str | Path, dq_threshold: float = 0.15, window: int = 50):
        self.alerts_path = Path(alerts_path)
        self.alerts_path.parent.mkdir(parents=True, exist_ok=True)
        self.counters: Counter = Counter()
        self.alerts: list[dict] = []
        self._recent: deque[bool] = deque(maxlen=window)
        self._threshold = dq_threshold
        self._cooldown = 0

    def inc(self, name: str, n: int = 1) -> None:
        self.counters[name] += n

    def alert(self, kind: str, **detail) -> None:
        entry = {"ts": datetime.now(timezone.utc).isoformat(), "kind": kind, **detail}
        self.alerts.append(entry)
        self.counters[f"alert.{kind}"] += 1
        monitor_log.warning("ALERT %s %s", kind, json.dumps(detail, default=str))
        with self.alerts_path.open("a") as fh:
            fh.write(json.dumps(entry, default=str) + "\n")

    def record_outcome(self, ok: bool) -> None:
        """Alert when the rolling failure rate exceeds the threshold (with cooldown)."""
        self._recent.append(ok)
        self._cooldown = max(0, self._cooldown - 1)
        if len(self._recent) == self._recent.maxlen and self._cooldown == 0:
            rate = self._recent.count(False) / len(self._recent)
            if rate > self._threshold:
                self.alert("data_quality_failure_rate", rate=round(rate, 3), threshold=self._threshold)
                self._cooldown = self._recent.maxlen

    def summary(self) -> dict:
        return dict(sorted(self.counters.items()))

# ======================================================================
# SINK
# ======================================================================
SQL_TYPES = {"string": "TEXT", "int": "INTEGER", "float": "REAL", "bool": "INTEGER", "timestamp": "TEXT"}


class SQLiteSink:
    def __init__(self, db_path: str | Path, registry: SchemaRegistry, retries: int = 3):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.registry = registry
        self.retries = retries
        self._buffer: list[dict] = []
        self._conn = sqlite3.connect(self.db_path)
        self._ensure_table()

    @property
    def pending(self) -> int:
        return len(self._buffer)

    def add(self, row: dict) -> None:
        self._buffer.append(row)

    def _wanted_columns(self) -> dict[str, str]:
        cols = {n: SQL_TYPES[f.type] for n, f in self.registry.latest.fields.items()}
        cols.update(ENRICHMENT_COLUMNS)
        return cols

    def _ensure_table(self) -> list[str]:
        cols = self._wanted_columns()
        cur = self._conn.cursor()
        existing = {r[1] for r in cur.execute("PRAGMA table_info(readings)")}
        added = []
        if not existing:
            defs = ", ".join(f'"{n}" {t}' for n, t in cols.items())
            cur.execute(f"CREATE TABLE readings ({defs}, PRIMARY KEY (device_id, timestamp))")
        else:
            for n, t in cols.items():
                if n not in existing:
                    cur.execute(f'ALTER TABLE readings ADD COLUMN "{n}" {t}')
                    added.append(n)
        self._conn.commit()
        return added

    def flush(self) -> int:
        """Write buffered rows atomically. Raises if all retries fail (caller must NOT commit offsets)."""
        if not self._buffer:
            return 0
        for attempt in range(1, self.retries + 1):
            try:
                self._ensure_table()
                cols = list(self._wanted_columns())
                sql = (f'INSERT OR REPLACE INTO readings ({", ".join(chr(34)+c+chr(34) for c in cols)}) '
                       f'VALUES ({", ".join("?" * len(cols))})')
                with self._conn:
                    self._conn.executemany(sql, [tuple(r.get(c) for c in cols) for r in self._buffer])
                written, self._buffer = len(self._buffer), []
                return written
            except sqlite3.Error:
                if attempt == self.retries:
                    raise
                time.sleep(0.1 * 2 ** attempt)
        return 0

    def query(self, sql: str, params: tuple = ()) -> list[tuple]:
        return self._conn.execute(sql, params).fetchall()

    def close(self) -> None:
        self._conn.close()

# ======================================================================
# SOURCES
# ======================================================================
class MessageSource(Protocol):
    def poll(self, max_records: int, timeout: float) -> list[bytes]: ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


class InMemorySource:
    """Local stand-in for a broker so the pipeline runs without infrastructure."""

    def __init__(self):
        self._q: queue.Queue[bytes] = queue.Queue()
        self.commits = 0

    def publish(self, payload: bytes) -> None:
        self._q.put(payload)

    def poll(self, max_records: int, timeout: float) -> list[bytes]:
        out = []
        try:
            out.append(self._q.get(timeout=timeout))
            while len(out) < max_records:
                out.append(self._q.get_nowait())
        except queue.Empty:
            pass
        return out

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        pass


class KafkaSource:
    """Apache Kafka consumer (pip install kafka-python). Offsets are committed manually,
    only after the sink has durably written the batch -> at-least-once delivery."""

    def __init__(self, topic: str, bootstrap: str = "localhost:9092", group_id: str = "iot-ingest"):
        from kafka import KafkaConsumer  # lazy import: optional dependency
        self._consumer = KafkaConsumer(
            topic, bootstrap_servers=bootstrap, group_id=group_id,
            enable_auto_commit=False, auto_offset_reset="earliest")

    def poll(self, max_records: int, timeout: float) -> list[bytes]:
        batches = self._consumer.poll(timeout_ms=int(timeout * 1000), max_records=max_records)
        return [m.value for records in batches.values() for m in records]

    def commit(self) -> None:
        self._consumer.commit()

    def close(self) -> None:
        self._consumer.close()

# ======================================================================
# SIMULATOR
# ======================================================================
def generate_messages(n: int = 200, seed: int = 7) -> Iterator[bytes]:
    rnd = random.Random(seed)
    base = datetime(2026, 12, 14, tzinfo=timezone.utc)
    for i in range(n):
        dev = f"{rnd.choice('ABC')}-{rnd.randint(1, 5):03d}"
        ts = base + timedelta(seconds=i * 5)
        temp, hum = round(rnd.gauss(24, 4), 2), round(rnd.uniform(30, 70), 1)
        phase = min(3, int(i / (n / 4)))
        if phase == 0:    # v1 firmware
            msg = {"device_id": dev, "timestamp": ts.isoformat(), "temperature_c": temp, "humidity_pct": hum}
        elif phase == 1:  # new optional fields appear
            msg = {"device_id": dev, "timestamp": ts.isoformat(), "temperature_c": temp,
                   "humidity_pct": hum, "battery_level": rnd.randint(10, 100), "firmware": "2.1.0"}
        elif phase == 2:  # renamed keys, epoch timestamps, Fahrenheit, string-typed humidity
            msg = {"deviceId": dev, "ts": int(ts.timestamp()), "temp_f": round(temp * 9 / 5 + 32, 1),
                   "humidity": f"{hum}%", "battery_level": rnd.randint(10, 100), "firmware": "3.0.0"}
        else:             # yet another new field
            msg = {"deviceId": dev, "ts": int(ts.timestamp() * 1000), "temp_f": round(temp * 9 / 5 + 32, 1),
                   "humidity": f"{hum}%", "battery_level": rnd.randint(10, 100), "firmware": "3.0.0",
                   "signal_dbm": -rnd.randint(40, 90)}
        # inject faults
        if i % 41 == 40:
            msg.pop("device_id", None); msg.pop("deviceId", None)
        if i % 53 == 52:
            msg["temp_f" if "temp_f" in msg else "temperature_c"] = 999
        payload = json.dumps(msg).encode()
        yield b"{not valid json" if i % 37 == 36 else payload

# ======================================================================
# PIPELINE
# ======================================================================
log = logging.getLogger("pipeline")


class Pipeline:
    def __init__(self, source: MessageSource, sink: SQLiteSink, registry: SchemaRegistry,
                 monitor: Monitor, dlq_path: str | Path, batch_size: int = 25):
        self.source, self.sink, self.registry, self.monitor = source, sink, registry, monitor
        self.batch_size = batch_size
        self.dlq_path = Path(dlq_path)
        self.dlq_path.parent.mkdir(parents=True, exist_ok=True)
        self._alerted_type_drift: set[str] = set()  # alert once per distinct change, not per message

    # -- dead-letter queue ---------------------------------------------------
    def _dead_letter(self, payload: bytes, reason: str) -> None:
        self.monitor.inc("dead_lettered")
        self.monitor.record_outcome(False)
        with self.dlq_path.open("a") as fh:
            fh.write(json.dumps({"reason": reason, "payload": payload.decode("utf-8", "replace")}) + "\n")

    # -- one message -----------------------------------------------------------
    def handle(self, payload: bytes) -> bool:
        self.monitor.inc("received")
        try:
            raw = json.loads(payload)
            if not isinstance(raw, dict):
                raise ValueError("payload is not a JSON object")
        except ValueError as exc:
            self._dead_letter(payload, f"invalid_json: {exc}")
            return False

        record, renamed = normalize(raw)
        schema = self.registry.latest
        drift = detect_drift(record, renamed, schema)

        if drift.has_drift:
            self.monitor.inc("drift_events")
        if drift.new_fields:  # schema evolution without downtime
            try:
                version = self.registry.evolve(drift.new_fields)
                self.monitor.alert("schema_evolved", version=version.version, added=drift.new_fields)
                schema = version
            except IncompatibleSchemaError as exc:
                self.monitor.alert("schema_incompatible", error=str(exc), fields=drift.new_fields)
                self._dead_letter(payload, f"incompatible_schema: {exc}")
                return False
        if drift.type_changes:
            self.monitor.inc("type_coercions")
            signature = json.dumps(drift.type_changes, sort_keys=True)
            if signature not in self._alerted_type_drift:
                self._alerted_type_drift.add(signature)
                self.monitor.alert("type_drift", changes=drift.type_changes)
        if drift.renamed:
            self.monitor.inc("renamed_fields", len(drift.renamed))

        row, errors, warnings = validate_and_cast(record, schema)
        if warnings:
            self.monitor.inc("dq_warnings", len(warnings))
        if errors:
            self.monitor.inc("dq_failures")
            self._dead_letter(payload, "data_quality: " + "; ".join(errors))
            return False

        extras = {k: v for k, v in record.items() if k not in schema.fields and v is not None}
        self.sink.add(enrich(row, schema.version, extras))
        self.monitor.inc("accepted")
        self.monitor.record_outcome(True)
        return True

    # -- loop ------------------------------------------------------------------------
    def _flush(self) -> None:
        written = self.sink.flush()
        if written:
            self.source.commit()  # commit offsets only AFTER durable write
            self.monitor.inc("rows_written", written)

    def run(self, max_idle_polls: int | None = 3, poll_timeout: float = 0.2) -> None:
        idle = 0
        try:
            while True:
                messages = self.source.poll(self.batch_size, poll_timeout)
                if not messages:
                    idle += 1
                    self._flush()
                    if max_idle_polls is not None and idle >= max_idle_polls:
                        break
                    continue
                idle = 0
                for m in messages:
                    self.handle(m)
                if self.sink.pending >= self.batch_size:
                    self._flush()
        except KeyboardInterrupt:
            log.info("shutting down")
        finally:
            self._flush()

# ======================================================================
# ENTRY POINT
# ======================================================================
def build(source, out_dir: Path, compatibility="BACKWARD", batch_size=25):
    registry = SchemaRegistry([FieldSpec(*f) for f in INITIAL_SCHEMA], compatibility)
    sink = SQLiteSink(out_dir / "warehouse.db", registry)
    monitor = Monitor(out_dir / "alerts.jsonl")
    return Pipeline(source, sink, registry, monitor, out_dir / "dead_letter.jsonl", batch_size), registry, sink, monitor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["memory", "kafka"], default="memory")
    ap.add_argument("--messages", type=int, default=200)
    ap.add_argument("--topic", default="iot-telemetry")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--compat", default="BACKWARD", choices=["BACKWARD", "FORWARD", "FULL", "NONE"])
    ap.add_argument("--out", default="output")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    out = Path(args.out)
    out.mkdir(exist_ok=True)
    for f in ("warehouse.db", "alerts.jsonl", "dead_letter.jsonl"):  # fresh demo run
        (out / f).unlink(missing_ok=True)

    if args.source == "kafka":
        source = KafkaSource(args.topic, args.bootstrap)
        pipe, registry, sink, monitor = build(source, out, args.compat)
        pipe.run(max_idle_polls=None)  # run forever
        return
    source = InMemorySource()
    for payload in generate_messages(args.messages):
        source.publish(payload)
    pipe, registry, sink, monitor = build(source, out, args.compat)
    pipe.run()

    print("\n=== METRICS ===")
    for k, v in monitor.summary().items():
        print(f"{k:28s} {v}")
    print("\n=== SCHEMA VERSIONS ===")
    for v in registry.versions:
        print(f"v{v.version}: {', '.join(v.fields)}")
    print("\n=== SAMPLE ROWS (latest) ===")
    for row in sink.query("SELECT device_id, timestamp, temperature_c, humidity_pct, battery_level, "
                          "region, schema_version FROM readings ORDER BY timestamp DESC LIMIT 3"):
        print(row)


def produce_cli():
    """Publish simulated drifting telemetry to Kafka:  python producer.py --messages 200"""
    import time
    from kafka import KafkaProducer
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="iot-telemetry")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--messages", type=int, default=200)
    ap.add_argument("--delay", type=float, default=0.05)
    a = ap.parse_args()
    p = KafkaProducer(bootstrap_servers=a.bootstrap)
    for payload in generate_messages(a.messages):
        p.send(a.topic, payload)
        time.sleep(a.delay)
    p.flush()
    print("published", a.messages, "messages")


if __name__ == "__main__":
    main()
