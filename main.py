"""Entry point.  python main.py                 -> local demo (in-memory queue)
                 python main.py --source kafka  -> consume from Kafka (see README)"""
import argparse
import logging
from pathlib import Path

from pipeline.config import INITIAL_SCHEMA
from pipeline.monitor import Monitor
from pipeline.pipeline import Pipeline
from pipeline.schema import FieldSpec, SchemaRegistry
from pipeline.simulator import generate_messages
from pipeline.sink import SQLiteSink
from pipeline.sources import InMemorySource, KafkaSource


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


if __name__ == "__main__":
    main()
