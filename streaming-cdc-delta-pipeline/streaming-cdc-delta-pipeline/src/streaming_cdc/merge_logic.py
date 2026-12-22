"""MERGE (upsert) decision logic -- the heart of the CDC pipeline.

The same rules are expressed three ways in this repo, deliberately:

* here, in pure Python, so every branch is unit-tested without Spark;
* in ``sql/merge_upsert.sql`` as a Delta ``MERGE INTO`` statement;
* in ``spark_pipeline.py`` via ``foreachBatch`` + DeltaTable.merge().

Decision table (existing target row vs incoming event)
------------------------------------------------------
===================  ======================  ================================
Existing row         Incoming event          Action
===================  ======================  ================================
none                 C / U / R               INSERT
none                 D                       INSERT_TOMBSTONE
older version        C / U / R               UPDATE
older version        D                       DELETE (soft: tombstone)
newer/equal version  any                     SKIP_STALE
same event_id        any                     SKIP_DUPLICATE
tombstone (older)    C / U (newer)           UPDATE (resurrection is legal:
                                             the customer re-registered)
===================  ======================  ================================

Why tombstones instead of physically deleting?
    Events can arrive out of order.  If a DELETE is physically applied and
    an older UPDATE arrives afterwards, there is no row left to compare
    versions against and the deleted customer "comes back from the dead".
    Keeping a tombstone row (``is_deleted = true`` + version) lets the
    version guard reject that stale UPDATE.  A periodic compaction job can
    purge old tombstones once they are safely behind the watermark.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any

from streaming_cdc.events import ChangeEvent, Operation, format_ts


class MergeAction(str, Enum):
    INSERT = "INSERT"
    INSERT_TOMBSTONE = "INSERT_TOMBSTONE"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    SKIP_STALE = "SKIP_STALE"
    SKIP_DUPLICATE = "SKIP_DUPLICATE"

    @property
    def is_write(self) -> bool:
        return self in {
            MergeAction.INSERT,
            MergeAction.INSERT_TOMBSTONE,
            MergeAction.UPDATE,
            MergeAction.DELETE,
        }


@dataclass
class TargetRow:
    """One row of the silver Delta table (current state per entity)."""

    entity_id: str
    payload: dict[str, Any] = field(default_factory=dict)
    is_deleted: bool = False
    # Version = ordering key of the last applied event.
    last_event_ts: datetime | None = None
    last_sequence: int = -1
    last_event_id: str | None = None
    source: str = "synthetic-crm"

    @property
    def version(self) -> tuple[datetime, int] | None:
        if self.last_event_ts is None:
            return None
        return (self.last_event_ts, self.last_sequence)

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity_id": self.entity_id,
            **self.payload,
            "is_deleted": self.is_deleted,
            "last_event_ts": format_ts(self.last_event_ts)
            if self.last_event_ts
            else None,
            "last_sequence": self.last_sequence,
            "last_event_id": self.last_event_id,
            "source": self.source,
        }


def decide_merge(existing: TargetRow | None, event: ChangeEvent) -> MergeAction:
    """Decide what applying ``event`` to ``existing`` should do.

    Pure function, no I/O: given the same inputs it always returns the same
    action, which is what makes the whole pipeline replay-safe and testable.
    """
    if existing is None:
        # A delete for a key we have never seen still writes a tombstone,
        # so an older create/update arriving later cannot resurrect it.
        if event.operation is Operation.DELETE:
            return MergeAction.INSERT_TOMBSTONE
        return MergeAction.INSERT

    if existing.last_event_id == event.event_id:
        return MergeAction.SKIP_DUPLICATE

    existing_version = existing.version
    if existing_version is not None and event.ordering_key <= existing_version:
        # Out-of-order or replayed old event: the stored row is already at
        # least as new, so applying this would move state backwards.
        return MergeAction.SKIP_STALE

    if event.operation is Operation.DELETE:
        return MergeAction.DELETE
    return MergeAction.UPDATE


def apply_event(
    existing: TargetRow | None, event: ChangeEvent
) -> tuple[TargetRow | None, MergeAction]:
    """Apply one event, returning (new row or unchanged row, action taken)."""
    action = decide_merge(existing, event)

    if action in (MergeAction.SKIP_STALE, MergeAction.SKIP_DUPLICATE):
        return existing, action

    if action is MergeAction.INSERT_TOMBSTONE:
        return (
            TargetRow(
                entity_id=event.entity_id,
                payload={},
                is_deleted=True,
                last_event_ts=event.event_ts,
                last_sequence=event.sequence,
                last_event_id=event.event_id,
                source=event.source,
            ),
            action,
        )

    if action is MergeAction.DELETE:
        assert existing is not None  # guaranteed by decide_merge
        # Soft delete: keep the last known payload for audit/debugging,
        # flip the flag, and advance the version.
        return (
            TargetRow(
                entity_id=existing.entity_id,
                payload=dict(existing.payload),
                is_deleted=True,
                last_event_ts=event.event_ts,
                last_sequence=event.sequence,
                last_event_id=event.event_id,
                source=event.source,
            ),
            action,
        )

    # INSERT or UPDATE: payload is the full new row state (CDC "after" image).
    return (
        TargetRow(
            entity_id=event.entity_id,
            payload=dict(event.payload),
            is_deleted=False,
            last_event_ts=event.event_ts,
            last_sequence=event.sequence,
            last_event_id=event.event_id,
            source=event.source,
        ),
        action,
    )


def row_from_dict(raw: Mapping[str, Any]) -> TargetRow:
    """Rebuild a TargetRow from ``to_dict()`` output (checkpoint restore)."""
    from streaming_cdc.events import parse_ts

    meta = {"entity_id", "is_deleted", "last_event_ts", "last_sequence",
            "last_event_id", "source"}
    return TargetRow(
        entity_id=str(raw["entity_id"]),
        payload={k: v for k, v in raw.items() if k not in meta},
        is_deleted=bool(raw.get("is_deleted", False)),
        last_event_ts=parse_ts(raw["last_event_ts"])
        if raw.get("last_event_ts")
        else None,
        last_sequence=int(raw.get("last_sequence", -1)),
        last_event_id=raw.get("last_event_id"),
        source=str(raw.get("source", "synthetic-crm")),
    )
