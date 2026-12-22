"""Deduplication and watermarking (pure Python, unit-tested).

Why duplicates happen in real streams
-------------------------------------
Streaming systems usually guarantee *at-least-once* delivery: a producer
retries after a timeout, a broker redelivers after a consumer crash, or a
checkpoint replay re-reads a micro-batch.  The pipeline must therefore be
*idempotent* -- applying the same event twice must not change the result.

Two complementary defences are implemented here:

1. **Deduplicate by ``event_id``** -- the exact same event seen again is
   dropped.  In Spark this is ``dropDuplicates(["event_id"])`` (with a
   watermark, so Spark knows how long to remember ids; see below).
2. **Version guard in the MERGE** (``merge_logic.decide_merge``) -- an event
   that is older than the row already stored is skipped, so even a duplicate
   that slips past (1) cannot resurrect stale state.

Watermarking
------------
A watermark is the pipeline's promise: "I believe all events with event time
<= watermark have arrived."  It is typically ``max(event_ts seen) - allowed
lateness``.  Events arriving behind the watermark are *late*: Spark can drop
them (bounding state/memory), or route them to a late-data table for review.
This project counts and reports late events instead of silently dropping
them -- silent data loss is worse than a visible quality metric.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from streaming_cdc.events import ChangeEvent


@dataclass
class DedupResult:
    kept: list[ChangeEvent] = field(default_factory=list)
    duplicates: list[ChangeEvent] = field(default_factory=list)

    @property
    def duplicate_rate(self) -> float:
        total = len(self.kept) + len(self.duplicates)
        return (len(self.duplicates) / total) if total else 0.0


def deduplicate(
    events: Iterable[ChangeEvent],
    seen_event_ids: set[str] | None = None,
) -> DedupResult:
    """Drop repeat ``event_id`` values, keeping the first occurrence.

    ``seen_event_ids`` carries ids from previous micro-batches (restored from
    the checkpoint in the local simulator).  It is mutated in place so the
    caller can persist it -- that persistence is what makes replay safe.
    """
    seen: set[str] = seen_event_ids if seen_event_ids is not None else set()
    result = DedupResult()
    for event in events:
        if event.event_id in seen:
            result.duplicates.append(event)
        else:
            seen.add(event.event_id)
            result.kept.append(event)
    return result


def compute_watermark(
    events: Iterable[ChangeEvent],
    allowed_lateness: timedelta = timedelta(minutes=2),
    previous_watermark: datetime | None = None,
) -> datetime | None:
    """Watermark = max event time seen - allowed lateness.

    Watermarks only ever move *forward*; a batch of old replayed events must
    never drag the watermark backwards.
    """
    event_list = list(events)
    if not event_list:
        return previous_watermark
    candidate = max(e.event_ts for e in event_list) - allowed_lateness
    if previous_watermark is not None and previous_watermark > candidate:
        return previous_watermark
    return candidate


def split_late_events(
    events: Iterable[ChangeEvent],
    watermark: datetime | None,
) -> tuple[list[ChangeEvent], list[ChangeEvent]]:
    """Split into (on-time, late) relative to ``watermark``.

    An event is late when its event time is at or behind the watermark --
    i.e. the pipeline had already declared that period complete.
    """
    on_time: list[ChangeEvent] = []
    late: list[ChangeEvent] = []
    for event in events:
        if watermark is not None and event.event_ts <= watermark:
            late.append(event)
        else:
            on_time.append(event)
    return on_time, late
