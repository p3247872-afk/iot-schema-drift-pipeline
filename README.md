# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

Streaming pipeline that consumes JSON sensor messages from a message queue (Apache Kafka),
validates/transforms them against an **evolving, versioned schema**, and loads analytics-ready
records into a warehouse using **micro-batch** writes, with **monitoring and alerting**.

```
Kafka / queue ─► Consumer ─► Normalise ─► Drift detect ─► Schema registry (evolve)
                                                              │
                      Dead-letter file ◄── invalid ◄── Validate + cast ─► Enrich ─► Micro-batch sink ─► warehouse
                                         Monitor (metrics + alerts) observes every stage
```

## Quick start (no infrastructure needed)
```bash
python main.py                              # demo: 200 drifting messages via in-memory queue
python -m unittest test_pipeline -v     # tests
```
Output goes to `output/`: `warehouse.db` (SQLite table `readings`), `alerts.jsonl`, `dead_letter.jsonl`.

### With real Kafka
```bash
docker compose up -d
pip install kafka-python
python main.py --source kafka &             # consumer
python producer.py --messages 200           # simulated devices
```

## Requirement mapping
| Requirement | Where |
|---|---|
| Streaming consumer (Kafka) | `main.py` (sources section) – `KafkaSource` (manual offset commit) + `InMemorySource` |
| Schema management for drift (versioning / compatibility modes) | `main.py` (schema section) – `SchemaRegistry`, modes `BACKWARD`/`FORWARD`/`FULL`/`NONE` |
| JSON → structured records: normalisation, casting, enrichment | `main.py` (transform section) |
| Warehouse writes via batch / micro-batch | `main.py` (sink section) – buffered, atomic, idempotent |
| Monitoring & alerting for schema changes and data quality | `main.py` (monitor section) |

## Schema drift strategy
| Drift | Handling |
|---|---|
| **New field** appears | Auto-evolve: registered as a new **optional** field (always BACKWARD compatible) → new schema version, `ALTER TABLE ADD COLUMN`, alert `schema_evolved`. Old rows stay NULL. |
| **Incompatible change** (new *required* field, type narrowing) | Rejected by the registry → message dead-lettered, alert `schema_incompatible`. |
| **Renamed field** (`deviceId`, `ts`, `temp`) | Alias map in `config.py` maps variants to canonical names. |
| **Unit change** (`temp_f`) | Converted to `temperature_c`. |
| **Type change** (`"45%"` instead of `45.0`, epoch ms vs ISO) | Safe coercion; one `type_drift` alert per distinct change. Un-castable → warning (optional) or dead-letter (required). |
| **Missing field** | Optional → NULL; required → dead-letter. |

## Data quality & reliability
* Range checks (`temperature_c`, `humidity_pct`), invalid JSON and missing required fields → `dead_letter.jsonl` with the reason.
* Rolling failure-rate alert (`data_quality_failure_rate`) when > 15% of last 50 messages fail.
* **At-least-once delivery**: offsets are committed only after a successful sink flush; flush retries with backoff.
* **Idempotent sink**: `PRIMARY KEY (device_id, timestamp)` + `INSERT OR REPLACE`, so replays create no duplicates.
* Graceful shutdown flushes the buffer.

## Enrichment
`temperature_f`, `is_anomaly` (>= 60 °C), `region` (from device-id prefix), `ingested_at`, `schema_version`, and `extras` (JSON of unknown values).

## Demo result (200 messages, 4 firmware "phases")
188 accepted, 12 dead-lettered (5 invalid JSON, 4 missing `device_id`, 3 out-of-range); schema evolved v1 → v3 with zero downtime.

## Layout
```
main.py             # whole pipeline: config, schema registry, transforms, monitor, sink, sources, simulator, loop
producer.py         # Kafka producer for the simulator
test_pipeline.py    # unit + end-to-end tests
docker-compose.yml  requirements.txt  README.md
```
