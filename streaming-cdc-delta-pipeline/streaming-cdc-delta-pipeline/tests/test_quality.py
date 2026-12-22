import unittest

from helpers import PAYLOAD, make_event
from streaming_cdc.merge_logic import TargetRow
from streaming_cdc.quality import reconcile, validate_events


class TestValidateEvents(unittest.TestCase):
    def test_clean_event_passes(self):
        report = validate_events([make_event()])
        self.assertTrue(report.passed)
        self.assertEqual(report.events_checked, 1)

    def test_missing_required_field_flagged(self):
        payload = dict(PAYLOAD, email="")
        report = validate_events([make_event(payload=payload)])
        checks = {issue.check for issue in report.issues}
        self.assertIn("missing_required_field", checks)

    def test_invalid_email_and_unknown_status_flagged(self):
        payload = dict(PAYLOAD, email="not-an-email", status="pending-forever")
        report = validate_events([make_event(payload=payload)])
        checks = {issue.check for issue in report.issues}
        self.assertEqual(checks, {"invalid_email", "unknown_status"})

    def test_delete_without_payload_is_not_a_quality_issue(self):
        self.assertTrue(validate_events([make_event(operation="D")]).passed)

    def test_excessive_ingest_lag_flagged(self):
        event = make_event(ingest_delay_s=7200)  # 2 hours
        checks = {i.check for i in validate_events([event]).issues}
        self.assertIn("excessive_ingest_lag", checks)


class TestReconcile(unittest.TestCase):
    def test_reconciled_when_active_plus_tombstone_covers_source(self):
        target = {
            "CUST-1": TargetRow("CUST-1", payload=dict(PAYLOAD)),
            "CUST-2": TargetRow("CUST-2", payload={}, is_deleted=True),
        }
        report = reconcile(["CUST-1", "CUST-2"], target)
        self.assertTrue(report.reconciled)
        self.assertEqual(report.target_active, 1)
        self.assertEqual(report.target_tombstoned, 1)

    def test_missing_entity_detected(self):
        report = reconcile(["CUST-1", "CUST-9"], {"CUST-1": TargetRow("CUST-1", payload=dict(PAYLOAD))})
        self.assertFalse(report.reconciled)
        self.assertEqual(report.missing_in_target, ["CUST-9"])

    def test_active_row_without_payload_detected(self):
        report = reconcile(["CUST-1"], {"CUST-1": TargetRow("CUST-1", payload={})})
        self.assertEqual(report.active_without_payload, ["CUST-1"])


if __name__ == "__main__":
    unittest.main()
