# Streaming CDC → Delta Lake Pipeline

A Structured Streaming / CDC-style ELT pipeline that turns a stream of
change events (creates, updates, deletes) into an always-current Delta Lake
table — with watermarking, deduplication, version-guarded `MERGE` upserts,
data-quality checks and reconciliation.

Built by **Bhargav Ambati**, UK Data Engineer (6+ years; Azure Databricks,
Azure Data Factory, PySpark, Delta Lake, data quality & governance) as a
portfolio project. **All data is synthetic** (invented names,
`example.com` emails) and there is no employer-confidential material or any
secret in this repo.

> **Honest scope, up front:** the pipeline *logic* (event ordering, dedup,
> watermark, MERGE decisions, quality/reconciliation, checkpoint replay) is
> implemented in pure Python, runs locally with zero installs, and is covered
> by 39 unit tests. The Spark/Databricks, Databricks Jobs and Airflow files
> are **cloud templates**: syntax-checked in CI, written to run on Databricks
> (Free Edition is enough), but not executed against a live workspace from
> this repo. See [What is tested where](#what-is-tested-where).

## Architecture

```mermaid
flowchart LR
    SRC["Source system<br/>(CRM / OLTP database)"] -->|"CDC change events<br/>C / U / D, event_id, LSN"| BRONZE
    subgraph LAKE["Delta Lake (medallion)"]
        BRONZE["Bronze<br/>append-only raw events<br/>(replayable source of truth)"]
        SILVER["Silver<br/>current state per customer<br/>+ tombstones + version"]
        GOLD["Gold<br/>active customers<br/>by city / status"]
        BRONZE -->|"readStream + watermark<br/>+ dropDuplicates(event_id)"| MERGE
        MERGE["foreachBatch<br/>latest event per key<br/>→ version-guarded MERGE"] --> SILVER
        SILVER --> GOLD
    end
    CKPT["Checkpoint<br/>(offsets + dedup state)"] -.->|"restart / replay safely"| MERGE
    SILVER --> DQ["Quality + reconciliation gate<br/>missing / duplicate / stale checks"]
    DQ -->|"fail loudly"| ALERT["Job failure + alert"]
    ORCH["Databricks Jobs<br/>or Airflow"] -.->|"schedule / trigger"| MERGE
```

**Flow:** CDC events land append-only in bronze. A Structured Streaming query
reads bronze as a stream, applies an event-time watermark and deduplicates
by `event_id`, then each micro-batch is collapsed to the latest event per
customer and `MERGE`d into silver with a version guard, so duplicates,
replays and out-of-order events cannot corrupt current state. Deletes are
soft (tombstones). A quality/reconciliation gate then proves every source
entity is accounted for in silver before gold aggregates are trusted.

## Key concepts (the interview-relevant bits)

| Concept | How this project handles it |
|---|---|
| **CDC event model** | `event_id`, `entity_id` (PK), operation `C/U/D/R`, `event_ts`, `ingest_ts`, source `sequence` (LSN), payload ("after" image). Event time ≠ ingest time — see `src/streaming_cdc/events.py`. |
| **Ordering** | Per entity, events order by `(event_ts, sequence)`; the sequence breaks timestamp ties in true commit order. |
| **At-least-once delivery** | Assumed, not fought. Dedup by `event_id` **plus** an idempotent MERGE makes replays harmless. |
| **Watermarking** | `max(event_ts) − allowed lateness` (2 min in the demo). Bounds dedup state in Spark; late events are counted and reported, never silently dropped. |
| **Checkpointing** | Spark `checkpointLocation` + Delta transaction log = exactly-once *effect*. Locally, a JSON checkpoint (processed ids, watermark, silver) demonstrates restore-then-replay safety in tests. |
| **MERGE upsert** | Latest-per-key source (Delta rejects multi-match merges), version guard `(event_ts, sequence) > stored version`, soft deletes/tombstones so stale updates can't resurrect deleted rows. Expressed in Python, SQL and PySpark — same rules, three dialects. |
| **Data quality** | Contract checks (required fields, email shape, allowed statuses), ingest-lag/freshness, duplicate & late rates. |
| **Reconciliation** | Every entity seen in bronze must exist in silver exactly once — active or tombstoned. Missing/unexpected/payload-less rows fail the gate. |
| **Orchestration** | Databricks Jobs YAML (scheduled, `availableNow` trigger, quality task depends on merge task) and an Airflow DAG example (orchestrate in Airflow, compute in Databricks; retries safe because the merge is idempotent). |
| **CI** | GitHub Actions: Python 3.11/3.12, compile-check all files (incl. cloud templates), YAML/JSON validation, pytest, ruff. |

## Repository layout

```
├── src/streaming_cdc/
│   ├── events.py          # CDC event model, ordering, latest-per-key
│   ├── dedup.py           # deduplication + watermark + late-event split
│   ├── merge_logic.py     # MERGE decision table (pure Python, unit-tested)
│   ├── quality.py         # data-contract checks + reconciliation
│   ├── generator.py       # deterministic synthetic event generator
│   ├── local_pipeline.py  # bronze→silver micro-batch simulator + checkpoint
│   ├── spark_pipeline.py  # Databricks Structured Streaming template
│   └── cli.py             # generate / run command-line entry point
├── notebooks/databricks_streaming_cdc.py   # Databricks notebook (seed/merge/quality)
├── dags/airflow_cdc_dag.py                 # Airflow orchestration example
├── config/
│   ├── pipeline.example.yaml               # config example (no secrets)
│   └── databricks_job.yaml                 # Databricks Jobs definition template
├── sql/merge_upsert.sql                    # Delta MERGE statement
├── sql/quality_checks.sql                  # quality/reconciliation queries
├── data/sample_events.jsonl                # 24 synthetic events (seed 42)
├── scripts/                                # generate sample / run local demo
├── tests/                                  # 39 tests, no Spark required
├── docs/runbook.md                         # operations: replay, recovery, purge
├── .github/workflows/ci.yml
├── pyproject.toml / requirements.txt / .gitignore
└── README.md
```

## Run it locally (no Spark, no cloud, no installs)

Requires Python 3.10+. The core uses only the standard library.

```bash
git clone <your-fork-url> streaming-cdc-delta-pipeline
cd streaming-cdc-delta-pipeline

# Run the micro-batch simulator over the sample events
python3 scripts/run_local_demo.py

# Regenerate the synthetic sample data (deterministic, seed 42)
python3 scripts/generate_sample_events.py

# Run the tests (unittest, zero installs) ...
PYTHONPATH=src:tests python3 -m unittest discover -s tests -v

# ... or with pytest, the way CI runs them
pip install -e ".[dev]"
python -m pytest -q
```

The sample stream deliberately contains one duplicate delivery, an
out-of-order pair, a delete followed by a stale update, and a very late
event. Actual local output (batch size 8):

```
{"batch_id": 1, "duplicates_dropped": 0, "late_events": 0, "merge_actions": {"INSERT": 8}, "quality_issues": 0, "received": 8, "watermark": "2026-12-18T09:58:40Z"}
{"batch_id": 2, "duplicates_dropped": 0, "late_events": 0, "merge_actions": {"INSERT": 4, "UPDATE": 4}, "quality_issues": 0, "received": 8, "watermark": "2026-12-18T10:03:35Z"}
{"batch_id": 3, "duplicates_dropped": 1, "late_events": 1, "merge_actions": {"DELETE": 1, "SKIP_STALE": 1, "UPDATE": 3}, "quality_issues": 1, "received": 8, "watermark": "2026-12-18T10:09:40Z"}
...
Gold: active customers by city
{"Bristol": 1, "Cardiff": 1, "Glasgow": 2, "Leeds": 2, "London": 1, "Manchester": 4}
Reconciliation:
{"active_without_payload": [], "missing_in_target": [], "reconciled": true, "source_entities": 12, "target_active": 11, "target_tombstoned": 1, "unexpected_in_target": []}
```

Reading batch 3: the duplicate was dropped, the late event was counted (and
then skipped as stale by the version guard — it was older than the stored
row), one customer was deleted (tombstone), and reconciliation still passes:
12 source entities = 11 active + 1 tombstoned.

Checkpoint demo:

```bash
PYTHONPATH=src python3 -m streaming_cdc.cli run \
  --input data/sample_events.jsonl --checkpoint /tmp/cdc-checkpoint.json
# Restore and replay the same file: every event is a duplicate, silver unchanged
PYTHONPATH=src python3 -m streaming_cdc.cli run \
  --input data/sample_events.jsonl --restore /tmp/cdc-checkpoint.json
```

## Run it on Databricks (Free Edition)

1. Create a free Databricks workspace and a Unity Catalog schema, e.g.
   `main.cdc_demo`, plus a Volume for checkpoints
   (`/Volumes/main/cdc_demo/checkpoints/`).
2. Add this repo via **Git Folders** (or import
   `notebooks/databricks_streaming_cdc.py` as a notebook).
3. Run the notebook with widget `mode=seed_bronze` to create the synthetic
   bronze table (or land your own CDC events into bronze via Auto Loader /
   ADF CDC / Kafka — the downstream logic is source-agnostic).
4. Run with `mode=merge`. It creates silver if needed, then runs
   `readStream` → watermark → `dropDuplicates(["event_id"])` →
   `foreachBatch` MERGE with an `availableNow` trigger (drains and stops,
   so it schedules like a batch job). Switch the `trigger` widget to e.g.
   `1 minute` for a continuously running stream.
5. Run with `mode=quality` for the reconciliation gate, or schedule both
   tasks from `config/databricks_job.yaml` (adjust table/checkpoint paths
   and notebook path to your workspace first).
6. Inspect results: `SELECT * FROM main.cdc_demo.silver_customers` — note
   the tombstoned customer and the `last_event_*` version columns. Try
   re-running `mode=merge`: the checkpoint means nothing is reprocessed;
   delete the checkpoint and re-run to watch the idempotent MERGE replay
   the whole stream without changing silver.

> Each streaming query needs its **own** checkpoint directory. Never share
> or hand-edit one; to force a full replay, stop the query and delete the
> checkpoint deliberately (see `docs/runbook.md`).

## What is tested where

| Part | Locally executed | Syntax/parse-checked | Needs cloud to execute |
|---|:---:|:---:|:---:|
| Event model, ordering, dedup, watermark | ✅ 39 unit tests | ✅ | — |
| MERGE decision logic + idempotent replay | ✅ unit tests | ✅ | — |
| Quality checks + reconciliation | ✅ unit tests | ✅ | — |
| Local micro-batch simulator + JSON checkpoint | ✅ tests + demo above | ✅ | — |
| Synthetic generator + sample JSONL | ✅ deterministic, tested | ✅ JSON-validated in CI | — |
| `spark_pipeline.py` Structured Streaming MERGE | — | ✅ `compileall` in CI | Databricks / Spark + Delta |
| Databricks notebook + Jobs YAML | — | ✅ compile / YAML parse | Databricks workspace |
| Airflow DAG | — | ✅ `compileall` in CI | Airflow + Databricks provider |
| SQL MERGE / quality queries | — | reviewed against Python logic | Delta table |

## Design decisions & trade-offs

- **Bronze is append-only and never deduplicated.** It is the replayable
  source of truth; silver can always be rebuilt from it. Dedup happens on
  the way into silver, where the watermark bounds the state Spark must keep.
- **Tombstones over physical deletes.** Out-of-order delivery means a stale
  update can arrive after a delete; without a tombstone row (and its
  version) there is nothing to reject it against and the row resurrects.
  Purge tombstones periodically once safely behind the watermark
  (`docs/runbook.md`).
- **Late events are counted, then judged by the version guard** — not
  dropped unseen. In production I would route them to a late-data/quarantine
  table with an alert threshold on the late rate, because "late" usually
  means an upstream problem worth seeing.
- **`availableNow` trigger by default.** For most CDC-to-warehouse workloads
  minute-level freshness on a schedule beats an always-on cluster on cost,
  and it keeps exactly the same streaming semantics. The trigger is config,
  not code.
- **Pure-Python core, Spark shell.** Keeping the decision logic
  framework-free means it is fast to test, easy to review, and portable
  (the same rules are mirrored in SQL). Spark does what Spark is for:
  distributed execution, state management and the Delta commit.
- **No secrets anywhere.** Table names/paths are config; credentials belong
  in Databricks secret scopes / Azure Key Vault / Airflow Connections and
  are referenced by name only.

## Interview Q&A

**Q: Why not just reload the whole table every hour?**
Full reloads are simple and sometimes right. CDC wins when the source is
large, changes are a small fraction, freshness matters, or deletes must be
captured (a reload diff can miss *when* things changed). The cost is
complexity: ordering, dedup, tombstones — which is what this project
demonstrates handling explicitly.

**Q: How do you get exactly-once processing?**
Strictly, delivery is at-least-once; I aim for exactly-once *effect*.
Checkpointed offsets stop re-reading, dedup by `event_id` drops redelivery,
and the version-guarded MERGE is idempotent, so even a replayed micro-batch
leaves the table unchanged. Delta's transaction log makes each micro-batch
commit atomic.

**Q: What does the watermark actually do?**
It declares event-time completeness: "events older than the watermark are
late." In Spark it also bounds state — dedup ids and aggregation state older
than the watermark can be evicted, so memory doesn't grow forever. Tuning it
is a trade-off: too short drops legitimate late data, too long keeps state
(and delays results) — set it from the source's observed lateness, and
monitor the late rate.

**Q: An update arrives after the delete for the same customer. What happens?**
The delete wrote a tombstone with its version. The stale update's
`(event_ts, sequence)` is older, so the MERGE version guard skips it. A
genuinely *newer* create (customer re-registers) passes the guard and
resurrects the row legitimately. Both cases are unit-tested.

**Q: Why collapse to the latest event per key before the MERGE?**
Delta (correctly) rejects a MERGE where one target row matches multiple
source rows. A micro-batch can contain C→U→U for one customer; only the
final state needs to be applied. Collapsing with a window function
(`row_number()` over key, ordered by event time/sequence) also reduces
merge work.

**Q: How do you know the pipeline is correct / not silently losing data?**
Reconciliation: distinct entities in bronze vs active + tombstoned in
silver, duplicate-key checks, payload completeness, freshness
(`max(last_event_ts)`), duplicate/late rates. The quality task fails the
job on violation — a loud failure beats quietly wrong dashboards.

**Q: What breaks first at 100× volume?**
Small-file proliferation from frequent micro-batches (mitigate: trigger
interval, `OPTIMIZE`/liquid clustering, auto-compaction), MERGE cost on an
unclustered silver table (cluster/Z-order by `entity_id`), and dedup state
if the watermark is too generous. I'd also partition/cluster bronze by
ingest date and monitor streaming lag (`inputRowsPerSecond` vs
`processedRowsPerSecond`) before scaling compute.

**Q: How would schema evolution be handled?**
Bronze stores the raw payload, so new fields are never lost. Silver uses an
explicit schema; a new payload field is added via `ALTER TABLE ... ADD
COLUMNS` (Delta schema evolution) and the MERGE updated in the same change,
with the data-contract checks updated to match. Breaking changes (renamed
field, changed type) go through a versioned contract, not silent coercion.

**Q: Where do ADF / Airflow fit with Databricks?**
ADF is strong at ingestion/connectors (including its CDC capability into
ADLS/Delta bronze); Databricks does the streaming transform; orchestration
can be Databricks Jobs/Workflows, ADF pipelines, or Airflow triggering the
Databricks job (example DAG included). I keep one orchestrator in charge of
scheduling/retries/alerts to avoid double-triggering, and rely on merge
idempotency to make retries safe.

**Q: How do you test a streaming pipeline?**
Separate logic from framework: ordering, dedup, merge decisions and quality
rules as pure functions with fast unit tests (this repo); the Spark shell
kept thin. Then an integration run on Databricks with synthetic events
(including duplicates/out-of-order/late cases) and reconciliation
assertions, plus replay tests: run, checkpoint, replay, assert silver is
unchanged.

## Possible extensions

- Kafka / Event Hubs source with schema registry (Avro/JSON Schema) instead
  of a Delta bronze table.
- Delta Change Data Feed on silver to feed downstream gold/streaming
  consumers.
- Late-data quarantine table + alerting thresholds wired to job
  notifications.
- SCD Type 2 history table alongside current-state silver.
- Databricks Asset Bundles for deployable job/notebook definitions, and
  Unity Catalog grants as code.

## Licence

MIT — see `LICENSE`. Synthetic data only; no real customer or employer data
is used anywhere in this project.
