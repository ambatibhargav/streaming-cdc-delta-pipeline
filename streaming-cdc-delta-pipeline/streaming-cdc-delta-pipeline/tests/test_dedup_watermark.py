import unittest
from datetime import timedelta

from helpers import BASE, make_event
from streaming_cdc.dedup import compute_watermark, deduplicate, split_late_events


class TestDeduplicate(unittest.TestCase):
    def test_duplicate_event_id_dropped_first_kept(self):
        event = make_event()
        result = deduplicate([event, event, make_event(event_id="evt-2", sequence=2)])
        self.assertEqual(len(result.kept), 2)
        self.assertEqual(len(result.duplicates), 1)
        self.assertAlmostEqual(result.duplicate_rate, 1 / 3)

    def test_seen_ids_carry_across_batches(self):
        seen: set[str] = set()
        deduplicate([make_event()], seen)
        replay = deduplicate([make_event()], seen)  # same id, next batch
        self.assertEqual(len(replay.kept), 0)
        self.assertEqual(len(replay.duplicates), 1)

    def test_same_entity_different_events_are_not_duplicates(self):
        result = deduplicate([
            make_event(event_id="a", sequence=1),
            make_event(event_id="b", operation="U", offset_s=10, sequence=2),
        ])
        self.assertEqual(len(result.kept), 2)


class TestWatermark(unittest.TestCase):
    def test_watermark_is_max_event_time_minus_lateness(self):
        events = [make_event(offset_s=0), make_event(event_id="b", offset_s=3600, sequence=2)]
        wm = compute_watermark(events, allowed_lateness=timedelta(minutes=10))
        self.assertEqual(wm, BASE + timedelta(minutes=50))

    def test_watermark_never_moves_backwards(self):
        previous = BASE + timedelta(hours=2)
        wm = compute_watermark([make_event(offset_s=0)], previous_watermark=previous)
        self.assertEqual(wm, previous)

    def test_empty_batch_keeps_previous_watermark(self):
        previous = BASE
        self.assertEqual(compute_watermark([], previous_watermark=previous), previous)

    def test_split_late_events(self):
        watermark = BASE + timedelta(minutes=30)
        on_time, late = split_late_events(
            [make_event(event_id="a", offset_s=3600),
             make_event(event_id="b", offset_s=60, sequence=2)],
            watermark,
        )
        self.assertEqual([e.event_id for e in on_time], ["a"])
        self.assertEqual([e.event_id for e in late], ["b"])

    def test_no_watermark_means_nothing_is_late(self):
        on_time, late = split_late_events([make_event()], None)
        self.assertEqual(len(on_time), 1)
        self.assertEqual(late, [])


if __name__ == "__main__":
    unittest.main()
