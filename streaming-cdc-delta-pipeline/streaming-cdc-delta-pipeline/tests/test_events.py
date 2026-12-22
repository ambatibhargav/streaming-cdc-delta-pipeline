import unittest

from helpers import make_event
from streaming_cdc.events import (
    ChangeEvent,
    latest_event_per_entity,
    sort_events,
)


class TestChangeEvent(unittest.TestCase):
    def test_round_trip_dict(self):
        event = make_event()
        self.assertEqual(ChangeEvent.from_dict(event.to_dict()), event)

    def test_missing_field_rejected(self):
        with self.assertRaises(ValueError):
            ChangeEvent.from_dict({"event_id": "x"})

    def test_unknown_operation_rejected(self):
        with self.assertRaises(ValueError):
            make_event(operation="X")

    def test_empty_payload_rejected_for_update(self):
        with self.assertRaises(ValueError):
            make_event(operation="U", payload={})

    def test_delete_may_have_empty_payload(self):
        self.assertTrue(make_event(operation="D").is_delete)

    def test_ordering_key_breaks_timestamp_ties_with_sequence(self):
        first = make_event(event_id="a", offset_s=10, sequence=1)
        second = make_event(event_id="b", offset_s=10, sequence=2)
        self.assertLess(first.ordering_key, second.ordering_key)

    def test_sort_events_groups_by_entity_then_time(self):
        events = [
            make_event(event_id="1", entity_id="CUST-2", offset_s=0, sequence=1),
            make_event(event_id="2", entity_id="CUST-1", offset_s=50, sequence=2),
            make_event(event_id="3", entity_id="CUST-1", offset_s=10, sequence=3),
        ]
        self.assertEqual(
            [e.event_id for e in sort_events(events)], ["3", "2", "1"]
        )

    def test_latest_event_per_entity_picks_newest_not_last_delivered(self):
        newer = make_event(event_id="new", operation="U", offset_s=100, sequence=5)
        older = make_event(event_id="old", operation="U", offset_s=50, sequence=4)
        latest = latest_event_per_entity([newer, older])  # out of order
        self.assertEqual(latest["CUST-1"].event_id, "new")


if __name__ == "__main__":
    unittest.main()
