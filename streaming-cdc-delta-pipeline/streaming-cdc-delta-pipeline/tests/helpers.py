"""Shared test fixtures: a tiny factory for change events.

Written with ``unittest`` so the suite runs with zero installs
(``python -m unittest discover -s tests``) and is also collected by pytest.
"""

from datetime import datetime, timedelta, timezone

from streaming_cdc.events import ChangeEvent, Operation

BASE = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
PAYLOAD = {"name": "Test Person", "email": "test@example.com",
           "city": "London", "status": "active"}


def make_event(event_id="evt-1", entity_id="CUST-1", operation="C",
               offset_s=0, sequence=1, payload=None, ingest_delay_s=2):
    op = Operation.parse(operation)
    event_ts = BASE + timedelta(seconds=offset_s)
    if payload is None:
        payload = {} if op is Operation.DELETE else dict(PAYLOAD)
    return ChangeEvent(
        event_id=event_id,
        entity_id=entity_id,
        operation=op,
        event_ts=event_ts,
        ingest_ts=event_ts + timedelta(seconds=ingest_delay_s),
        sequence=sequence,
        payload=payload,
    )
