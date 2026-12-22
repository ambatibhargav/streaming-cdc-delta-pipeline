"""Deterministic synthetic CDC event generator.

Synthetic data only: invented names on the reserved ``example.com`` domain,
no real people, no employer data.  A fixed seed makes the sample file and
the tests reproducible -- the same command always produces the same events.

The generator deliberately injects the messy realities a CDC pipeline must
survive, each labelled so a reader can find them in the sample file:

* duplicate delivery      (same ``event_id`` sent twice)
* out-of-order delivery   (an older update arriving after a newer one)
* a delete followed by a stale update (must not resurrect the row)
* a very late event       (behind the watermark)
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from streaming_cdc.events import ChangeEvent, Operation

_FIRST = ["Aisha", "Ben", "Clara", "Dev", "Elena", "Farid", "Grace", "Hari",
          "Ines", "Jack", "Kavya", "Liam", "Meera", "Noah", "Priya", "Tom"]
_LAST = ["Ahmed", "Brown", "Clark", "Davies", "Evans", "Fischer", "Garcia",
         "Hughes", "Iyer", "Jones", "Khan", "Lopez", "Mehta", "Nair"]
_CITIES = ["London", "Manchester", "Leeds", "Bristol", "Glasgow", "Cardiff"]
_STATUSES = ["active", "active", "active", "suspended"]


def _payload(rng: random.Random, index: int) -> dict[str, str]:
    name = f"{rng.choice(_FIRST)} {rng.choice(_LAST)}"
    return {
        "name": name,
        "email": f"customer{index}@example.com",
        "city": rng.choice(_CITIES),
        "status": rng.choice(_STATUSES),
    }


def generate_events(
    n_customers: int = 12,
    seed: int = 42,
    start: datetime | None = None,
) -> list[ChangeEvent]:
    """Generate a small, deterministic, deliberately messy CDC stream."""
    rng = random.Random(seed)
    base = start or datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
    events: list[ChangeEvent] = []
    sequence = 0

    def emit(entity: str, op: Operation, offset_s: int,
             payload: dict | None = None, ingest_delay_s: int = 2) -> ChangeEvent:
        nonlocal sequence
        sequence += 1
        event_ts = base + timedelta(seconds=offset_s)
        event = ChangeEvent(
            event_id=f"evt-{sequence:06d}",
            entity_id=entity,
            operation=op,
            event_ts=event_ts,
            ingest_ts=event_ts + timedelta(seconds=ingest_delay_s),
            sequence=sequence,
            source="synthetic-crm",
            payload=payload or {},
        )
        events.append(event)
        return event

    # 1) Initial snapshot / creates.
    for i in range(1, n_customers + 1):
        emit(f"CUST-{1000 + i}", Operation.CREATE, offset_s=i * 5,
             payload=_payload(rng, i))

    # 2) Ordinary updates (city/status changes).
    for i in range(1, n_customers + 1, 2):
        payload = _payload(rng, i)
        payload["status"] = "active"
        emit(f"CUST-{1000 + i}", Operation.UPDATE, offset_s=300 + i * 5,
             payload=payload)

    # 3) A delete, then a STALE update for the same customer delivered after
    #    it (event time is older than the delete).  The tombstone + version
    #    guard must keep this customer deleted.
    emit("CUST-1003", Operation.DELETE, offset_s=600)
    stale = _payload(rng, 3)
    emit("CUST-1003", Operation.UPDATE, offset_s=540, payload=stale,
         ingest_delay_s=180)

    # 4) Out-of-order pair for one customer: newer update delivered first.
    newer = _payload(rng, 5)
    newer["city"] = "London"
    older = dict(newer, city="Leeds")
    emit("CUST-1005", Operation.UPDATE, offset_s=700, payload=newer)
    emit("CUST-1005", Operation.UPDATE, offset_s=660, payload=older,
         ingest_delay_s=90)

    # 5) Duplicate delivery: re-emit an earlier event verbatim (same id).
    events.append(events[0])

    # 6) A very late event (event time far behind the rest of the stream).
    late = _payload(rng, 7)
    emit("CUST-1007", Operation.UPDATE, offset_s=60, payload=late,
         ingest_delay_s=7200)

    return events
