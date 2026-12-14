import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[0]))

from main import (CastError, FieldSpec, IncompatibleSchemaError, InMemorySource, SchemaRegistry,
                  build, cast_value, generate_messages, normalize)


class PipelineTests(unittest.TestCase):
    def run_pipeline(self, payloads):
        tmp = Path(tempfile.mkdtemp())
        src = InMemorySource()
        for p in payloads:
            src.publish(p if isinstance(p, bytes) else json.dumps(p).encode())
        pipe, registry, sink, monitor = build(src, tmp, "BACKWARD", batch_size=10)
        pipe.run()
        return tmp, registry, sink, monitor, src

    def test_end_to_end_with_drift(self):
        _, registry, sink, monitor, src = self.run_pipeline(list(generate_messages(200)))
        m = monitor.summary()
        self.assertEqual(m["received"], 200)
        self.assertEqual((m["accepted"], m["dead_lettered"]), (188, 12))
        self.assertEqual(sink.query("SELECT COUNT(*) FROM readings")[0][0], 188)
        self.assertEqual(registry.latest.version, 3)   # v2: battery_level+firmware, v3: signal_dbm
        self.assertEqual(m["alert.schema_evolved"], 2)
        self.assertEqual(m["alert.type_drift"], 1)     # de-duplicated
        self.assertGreater(src.commits, 0)
        # rows written before a column existed keep NULL: no downtime, no rewrite
        self.assertGreater(sink.query("SELECT COUNT(*) FROM readings WHERE battery_level IS NULL")[0][0], 0)

    def test_renames_units_and_casts(self):
        *_, sink, _, _ = self.run_pipeline([{"deviceId": "A-1", "ts": 1765670400, "temp_f": 77, "humidity": "50%"}])
        self.assertEqual(sink.query("SELECT device_id, temperature_c, humidity_pct FROM readings")[0],
                         ("A-1", 25.0, 50.0))

    def test_idempotent_replay(self):
        msg = {"device_id": "A-1", "timestamp": "2026-12-14T00:00:00Z", "temperature_c": 20}
        *_, sink, _, _ = self.run_pipeline([msg, msg])
        self.assertEqual(sink.query("SELECT COUNT(*) FROM readings")[0][0], 1)

    def test_bad_data_goes_to_dlq(self):
        tmp, _, _, monitor, _ = self.run_pipeline([
            b"nope", {"timestamp": 1, "temperature_c": 1},
            {"device_id": "A", "timestamp": 1, "temperature_c": 500}])
        self.assertEqual(monitor.summary()["dead_lettered"], 3)
        self.assertEqual(len((tmp / "dead_letter.jsonl").read_text().splitlines()), 3)

    def test_compatibility_modes(self):
        reg = SchemaRegistry([FieldSpec("a", "int", True)], "BACKWARD")
        with self.assertRaises(IncompatibleSchemaError):
            reg.register({"a": FieldSpec("a", "int", True), "b": FieldSpec("b", "string", True)})
        with self.assertRaises(IncompatibleSchemaError):
            reg.register({"a": FieldSpec("a", "string", True)})
        self.assertEqual(reg.register({"a": FieldSpec("a", "float", True)}).version, 2)  # widening ok
        full = SchemaRegistry([FieldSpec("a", "int", True)], "FULL")
        with self.assertRaises(IncompatibleSchemaError):
            full.register({})

    def test_casting_helpers(self):
        self.assertEqual(cast_value("45%", "float"), 45.0)
        with self.assertRaises(CastError):
            cast_value("abc", "float")
        self.assertEqual(normalize({"Temp": 1})[0], {"temperature_c": 1})


if __name__ == "__main__":
    unittest.main()
