"""Local micro-batch simulator: bronze -> silver, with checkpointing.

This mirrors, in plain Python, what the Spark job does on Databricks:

    bronze  = append-only raw events (every event, exactly as received)
    silver  = current state per entity, maintained by MERGE/upsert
    gold    = simple aggregates over silver (active customers by city/status)

It exists so the *logic* can be run and tested on a laptop with no Spark,
no cloud account and no cost.  It is a teaching/simulator implementation --
it holds state in memory and is not a replacement for Delta Lake.

Checkpointing, in one paragraph
-------------------------------
A streaming query periodically writes a checkpoint: the source offsets it has
consumed plus the state needed to resume.  After a crash it restarts from
the last checkpoint instead of from the beginning (no reprocessing) or from
"now" (no data loss).  Here the checkpoint is a JSON file holding processed
event ids, the watermark, the batch number and the silver table, which is
enough to demonstrate safe replay: re-running a batch after restoring a
checkpoint changes nothing, because dedup + the version guard make every
event idempotent.  In Spark the same job is done by ``checkpointLocation``
plus Delta's transaction log, which together give exactly-once *effect* for
Delta sinks (the stream may replay, but the table ends up correct).
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from streaming_cdc.dedup import compute_watermark, deduplicate, split_late_events
from streaming_cdc.events import ChangeEvent, format_ts, latest_event_per_entity, parse_ts
from streaming_cdc.merge_logic import TargetRow, apply_event, row_from_dict
from streaming_cdc.quality import reconcile, validate_events


@dataclass
class BatchReport:
    batch_id: int
    received: int = 0
    duplicates_dropped: int = 0
    late_events: int = 0
    actions: Counter = field(default_factory=Counter)
    quality_issues: int = 0
    watermark: str | None = None

    def summary(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "received": self.received,
            "duplicates_dropped": self.duplicates_dropped,
            "late_events": self.late_events,
            "merge_actions": dict(self.actions),
            "quality_issues": self.quality_issues,
            "watermark": self.watermark,
        }


class LocalCdcPipeline:
    """Stateful bronze->silver simulator with JSON checkpoint/restore."""

    def __init__(self, allowed_lateness: timedelta = timedelta(minutes=2)):
        self.allowed_lateness = allowed_lateness
        self.bronze: list[ChangeEvent] = []          # raw, append-only
        self.silver: dict[str, TargetRow] = {}       # current state
        self.seen_event_ids: set[str] = set()        # dedup state
        self.seen_entity_ids: set[str] = set()       # for reconciliation
        self.watermark: datetime | None = None
        self.batch_id = 0

    # -- one micro-batch ------------------------------------------------------
    def process_batch(self, events: Iterable[ChangeEvent]) -> BatchReport:
        batch = list(events)
        self.batch_id += 1
        report = BatchReport(batch_id=self.batch_id, received=len(batch))

        # Bronze first: keep the raw events exactly as received, duplicates
        # and all.  Bronze is the replayable source of truth; silver can
        # always be rebuilt from it.
        self.bronze.extend(batch)
        self.seen_entity_ids.update(e.entity_id for e in batch)

        # Quality gate on the raw batch (reported, not silently dropped).
        report.quality_issues = len(validate_events(batch).issues)

        # Deduplicate by event_id across batches (seen ids survive restarts
        # via the checkpoint).
        deduped = deduplicate(batch, self.seen_event_ids)
        report.duplicates_dropped = len(deduped.duplicates)

        # Watermark from this batch, then classify lateness against the
        # *previous* watermark (an event cannot be late relative to itself).
        _on_time, late = split_late_events(deduped.kept, self.watermark)
        report.late_events = len(late)
        self.watermark = compute_watermark(
            deduped.kept, self.allowed_lateness, self.watermark
        )
        report.watermark = format_ts(self.watermark) if self.watermark else None

        # Collapse to the newest event per entity, then MERGE.  Late events
        # are still merged here (the version guard decides if they matter);
        # in production you might route them to a late-data table instead --
        # see README "Design decisions".
        for entity_id, event in sorted(
            latest_event_per_entity(deduped.kept).items()
        ):
            new_row, action = apply_event(self.silver.get(entity_id), event)
            report.actions[action.value] += 1
            if new_row is not None:
                self.silver[entity_id] = new_row
        return report

    # -- gold aggregates -------------------------------------------------------
    def gold_active_by(self, field_name: str = "city") -> dict[str, int]:
        counts = Counter(
            str(row.payload.get(field_name, "unknown"))
            for row in self.silver.values()
            if not row.is_deleted
        )
        return dict(sorted(counts.items()))

    def reconciliation(self):
        return reconcile(self.seen_entity_ids, self.silver)

    # -- checkpoint -------------------------------------------------------------
    def save_checkpoint(self, path: str | Path) -> None:
        """Persist resumable state as JSON (Spark: checkpointLocation)."""
        state = {
            "batch_id": self.batch_id,
            "watermark": format_ts(self.watermark) if self.watermark else None,
            "seen_event_ids": sorted(self.seen_event_ids),
            "seen_entity_ids": sorted(self.seen_entity_ids),
            "silver": [row.to_dict() for row in self.silver.values()],
        }
        Path(path).write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")

    @classmethod
    def restore_checkpoint(
        cls, path: str | Path,
        allowed_lateness: timedelta = timedelta(minutes=2),
    ) -> LocalCdcPipeline:
        state = json.loads(Path(path).read_text(encoding="utf-8"))
        pipeline = cls(allowed_lateness=allowed_lateness)
        pipeline.batch_id = int(state["batch_id"])
        pipeline.watermark = (
            parse_ts(state["watermark"]) if state.get("watermark") else None
        )
        pipeline.seen_event_ids = set(state["seen_event_ids"])
        pipeline.seen_entity_ids = set(state["seen_entity_ids"])
        pipeline.silver = {
            row["entity_id"]: row_from_dict(row) for row in state["silver"]
        }
        return pipeline
