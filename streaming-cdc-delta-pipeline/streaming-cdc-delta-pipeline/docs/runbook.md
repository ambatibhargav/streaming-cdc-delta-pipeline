# Operations runbook

Day-to-day operation of the CDC pipeline. Assumes the Databricks deployment
described in the README; the local simulator follows the same principles
with a JSON checkpoint file.

## Normal operation

- The job runs on schedule with an `availableNow` trigger: it drains all
  bronze events since the checkpoint, merges them into silver, runs the
  quality/reconciliation task, and stops.
- Healthy signals: job succeeds; reconciliation reports
  `missing = 0, duplicates = 0`; `max(last_event_ts)` in silver is within
  the expected freshness window; duplicate/late rates are near their
  baselines (small, non-zero is normal under at-least-once delivery).

## Alerts worth configuring

| Signal | Likely cause | First check |
|---|---|---|
| Reconciliation failure (missing entities) | Events lost or merge bug | Bronze distinct entities vs silver; recent code/config changes |
| Duplicate rate spike | Producer retries / broker redelivery | Upstream producer logs; bronze `event_id` duplication over time |
| Late rate spike | Upstream delay, clock skew, watermark too tight | Ingest lag distribution (`ingest_ts - event_ts`) by source |
| Freshness breach | Stream stalled, source stopped, job failing | Job run history; bronze max `ingest_ts`; checkpoint progress |
| Quality issues (contract) | Upstream schema/value change | Quarantined/flagged events; source release notes |

## Replay / backfill

The MERGE is idempotent, so replaying is safe:

1. **Partial replay (preferred):** re-land the affected events into bronze
   (or point the query at a bronze time range) and let the normal run merge
   them. The version guard ignores anything older than stored state.
2. **Full rebuild of silver:** stop the query, delete its checkpoint
   directory, truncate/drop silver, and re-run. The stream replays bronze
   from the beginning and rebuilds current state. Do this in a maintenance
   window — silver is incomplete until the replay finishes — and never
   delete a checkpoint while its query is running.
3. **Never** hand-edit checkpoint files or share one checkpoint directory
   between two streaming queries; each query owns its checkpoint.

## Tombstone purge

Tombstones (soft deletes) must live at least as long as a stale event could
still arrive — comfortably beyond the watermark plus the maximum upstream
redelivery window. A periodic job can then remove old tombstones, e.g.:

```sql
DELETE FROM main.cdc_demo.silver_customers
WHERE is_deleted = true
  AND last_event_ts < current_timestamp() - INTERVAL 90 DAYS;
```

Follow with `OPTIMIZE` (and `VACUUM` per your retention policy) so storage
is actually reclaimed. Keep the purge window generous: purging too early
re-opens the resurrection bug tombstones exist to prevent. Note any
legal/erasure requirement (e.g. GDPR) may require faster, verified removal
of payload data — treat that as a separate, audited process, not this purge.

## Schema changes

- **New payload field:** bronze already stores it raw. Add the column to
  silver (`ALTER TABLE ... ADD COLUMNS`), update the MERGE and the quality
  contract in one reviewed change, backfill from bronze if history matters.
- **Renamed/removed field or type change:** breaking change. Version the
  event contract, run old/new handling side by side during migration, and
  update reconciliation expectations before deploying.

## Cost / performance hygiene

- Prefer scheduled `availableNow` runs over an always-on cluster unless
  sub-minute freshness is a real requirement.
- Cluster/Z-order silver by `entity_id` (liquid clustering on Databricks)
  so MERGEs don't scan the whole table; enable auto-compaction / schedule
  `OPTIMIZE` to control small files from micro-batches.
- Watch streaming metrics (input vs processed rows/sec, batch duration)
  before scaling compute — CDC merges are usually I/O- and layout-bound,
  not CPU-bound.
