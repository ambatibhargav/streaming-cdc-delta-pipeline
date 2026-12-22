"""Change-event model for CDC (Change Data Capture).

A CDC stream does not send whole tables; it sends *what changed*, one event
per row change, in the order the source database committed them.  Tools such
as Debezium, Azure Data Factory CDC, or a database's native change feed all
produce roughly this shape:

    {
      "event_id":   "evt-000123",        # globally unique -> deduplication
      "entity_id":  "CUST-1001",         # primary key of the changed row
      "operation":  "U",                 # C=create, U=update, D=delete,
                                         # R=read/snapshot (initial load)
      "event_ts":   "2026-12-18T10:00:05Z",  # when it happened at source
      "ingest_ts":  "2026-12-18T10:00:07Z",  # when we received it
      "sequence":   123,                 # source LSN / commit order
      "source":     "synthetic-crm",
      "payload":    {"name": "...", "email": "...", "status": "active"}
    }

Two timestamps matter and they are *not* interchangeable:
  * event time  -> ordering, watermarking, "latest state wins"
  * ingest time -> latency monitoring, debugging delivery delays

All data in this repo is synthetic.  Never put real customer data, employer
data, or secrets in a portfolio repo.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class Operation(str, Enum):
    """CDC operation codes (Debezium-style single letters)."""

    CREATE = "C"
    UPDATE = "U"
    DELETE = "D"
    READ = "R"  # snapshot row emitted during an initial load

    @classmethod
    def parse(cls, raw: str) -> Operation:
        try:
            return cls(str(raw).strip().upper())
        except ValueError as exc:
            raise ValueError(
                f"Unknown CDC operation {raw!r}; expected one of C/U/D/R"
            ) from exc


def parse_ts(raw: str | datetime) -> datetime:
    """Parse an ISO-8601 timestamp into an aware UTC ``datetime``.

    Naive timestamps are a classic streaming bug (whose timezone?), so a
    missing offset is treated as UTC *explicitly* here rather than silently
    depending on the machine the code runs on.
    """
    if isinstance(raw, datetime):
        dt = raw
    else:
        text = str(raw).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_ts(dt: datetime) -> str:
    """Format as ISO-8601 UTC with a ``Z`` suffix, e.g. 2026-12-18T10:00:05Z."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class ChangeEvent:
    """One immutable CDC event.

    ``frozen=True`` because events are facts: once received they never change.
    Corrections arrive as *new* events, which is exactly how the Delta MERGE
    in this project applies them.
    """

    event_id: str
    entity_id: str
    operation: Operation
    event_ts: datetime
    ingest_ts: datetime
    sequence: int
    source: str = "synthetic-crm"
    payload: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Fail fast at the boundary.  A malformed event that reaches the
        # MERGE stage is far harder to debug than one rejected on arrival.
        if not str(self.event_id).strip():
            raise ValueError("event_id must not be empty")
        if not str(self.entity_id).strip():
            raise ValueError("entity_id (primary key) must not be empty")
        if not isinstance(self.operation, Operation):
            object.__setattr__(self, "operation", Operation.parse(self.operation))
        object.__setattr__(self, "event_ts", parse_ts(self.event_ts))
        object.__setattr__(self, "ingest_ts", parse_ts(self.ingest_ts))
        if int(self.sequence) < 0:
            raise ValueError("sequence (source LSN) must be >= 0")
        # DELETE events often carry only the key (or a "before" image);
        # every other operation must carry the new row state.
        if self.operation is not Operation.DELETE and not self.payload:
            raise ValueError(
                f"{self.operation.value} event {self.event_id} has an empty payload"
            )

    # -- ordering -----------------------------------------------------------
    @property
    def ordering_key(self) -> tuple[datetime, int]:
        """Total order for events about the same entity.

        Event time alone can tie (two changes in the same second), so the
        source sequence/LSN breaks ties in true commit order.
        """
        return (self.event_ts, int(self.sequence))

    @property
    def is_delete(self) -> bool:
        return self.operation is Operation.DELETE

    # -- (de)serialisation ---------------------------------------------------
    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ChangeEvent":
        missing = [
            k
            for k in ("event_id", "entity_id", "operation", "event_ts", "sequence")
            if k not in raw or raw[k] in (None, "")
        ]
        if missing:
            raise ValueError(f"Change event is missing required field(s): {missing}")
        return cls(
            event_id=str(raw["event_id"]),
            entity_id=str(raw["entity_id"]),
            operation=Operation.parse(str(raw["operation"])),
            event_ts=parse_ts(raw["event_ts"]),
            # ingest_ts defaults to event_ts for hand-written fixtures.
            ingest_ts=parse_ts(raw.get("ingest_ts") or raw["event_ts"]),
            sequence=int(raw["sequence"]),
            source=str(raw.get("source", "synthetic-crm")),
            payload=dict(raw.get("payload") or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "entity_id": self.entity_id,
            "operation": self.operation.value,
            "event_ts": format_ts(self.event_ts),
            "ingest_ts": format_ts(self.ingest_ts),
            "sequence": int(self.sequence),
            "source": self.source,
            "payload": dict(self.payload),
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)


def sort_events(events: Iterable[ChangeEvent]) -> list[ChangeEvent]:
    """Sort into application order: entity, then (event_ts, sequence).

    Grouping by entity first makes the per-key "latest wins" logic easy to
    reason about and mirrors how a Spark MERGE partitions work by key.
    """
    return sorted(events, key=lambda e: (e.entity_id, e.ordering_key))


def latest_event_per_entity(
    events: Iterable[ChangeEvent],
) -> dict[str, ChangeEvent]:
    """Collapse a batch to the newest event per entity.

    A micro-batch may contain C then U then U for the same customer; only the
    last state needs to hit the Delta table.  Collapsing first is also what
    makes a Spark ``MERGE`` safe: Delta rejects a merge where one target row
    matches multiple source rows, so the source *must* be one row per key.
    """
    latest: dict[str, ChangeEvent] = {}
    for event in events:
        current = latest.get(event.entity_id)
        if current is None or event.ordering_key > current.ordering_key:
            latest[event.entity_id] = event
    return latest
