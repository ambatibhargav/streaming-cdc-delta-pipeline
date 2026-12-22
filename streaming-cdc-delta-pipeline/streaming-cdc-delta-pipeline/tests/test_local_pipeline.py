import tempfile
import unittest
from pathlib import Path

from helpers import make_event
from streaming_cdc.generator import generate_events
from streaming_cdc.local_pipeline import LocalCdcPipeline


class TestLocalPipeline(unittest.TestCase):
    def test_end_to_end_with_generated_messy_stream(self):
        pipeline = LocalCdcPipeline()
        events = generate_events(n_customers=12, seed=42)
        reports = [
            pipeline.process_batch(events[i:i + 8])
            for i in range(0, len(events), 8)
        ]
        # The generator injects exactly one duplicate delivery.
        self.assertEqual(sum(r.duplicates_dropped for r in reports), 1)
        # CUST-1003 was deleted; its stale update must not resurrect it.
        self.assertTrue(pipeline.silver["CUST-1003"].is_deleted)
        # Out-of-order pair: the newer city (London) wins.
        self.assertEqual(pipeline.silver["CUST-1005"].payload["city"], "London")
        self.assertFalse(pipeline.silver["CUST-1005"].is_deleted)
        # Every source entity is accounted for in silver.
        self.assertTrue(pipeline.reconciliation().reconciled)
        # Gold excludes tombstones.
        self.assertEqual(
            sum(pipeline.gold_active_by("city").values()),
            pipeline.reconciliation().target_active,
        )

    def test_replaying_a_batch_changes_nothing(self):
        pipeline = LocalCdcPipeline()
        batch = [make_event(event_id="a", sequence=1),
                 make_event(event_id="b", entity_id="CUST-2", sequence=2)]
        pipeline.process_batch(batch)
        before = {k: v.to_dict() for k, v in pipeline.silver.items()}
        report = pipeline.process_batch(batch)  # exact replay
        after = {k: v.to_dict() for k, v in pipeline.silver.items()}
        self.assertEqual(before, after)
        self.assertEqual(report.duplicates_dropped, 2)

    def test_checkpoint_restore_then_replay_is_safe(self):
        pipeline = LocalCdcPipeline()
        batch = [make_event(event_id="a", sequence=1)]
        pipeline.process_batch(batch)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "checkpoint.json"
            pipeline.save_checkpoint(path)
            restored = LocalCdcPipeline.restore_checkpoint(path)
        self.assertEqual(restored.batch_id, 1)
        self.assertEqual(
            restored.silver["CUST-1"].to_dict(),
            pipeline.silver["CUST-1"].to_dict(),
        )
        # Replaying the pre-checkpoint batch after restore: all duplicates.
        report = restored.process_batch(batch)
        self.assertEqual(report.duplicates_dropped, 1)

    def test_late_event_is_counted_not_silently_dropped(self):
        pipeline = LocalCdcPipeline()
        pipeline.process_batch(
            [make_event(event_id="a", offset_s=7200, sequence=10)]
        )
        report = pipeline.process_batch(
            [make_event(event_id="late", entity_id="CUST-2",
                        offset_s=0, sequence=1)]
        )
        self.assertEqual(report.late_events, 1)


class TestGenerator(unittest.TestCase):
    def test_deterministic_for_a_given_seed(self):
        first = [e.to_json() for e in generate_events(seed=7)]
        second = [e.to_json() for e in generate_events(seed=7)]
        self.assertEqual(first, second)

    def test_synthetic_only_example_domain(self):
        for event in generate_events():
            email = event.payload.get("email", "")
            if email:
                self.assertTrue(email.endswith("@example.com"))


if __name__ == "__main__":
    unittest.main()
