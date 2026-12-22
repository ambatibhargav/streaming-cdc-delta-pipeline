import unittest

from helpers import PAYLOAD, make_event
from streaming_cdc.merge_logic import MergeAction, apply_event, decide_merge


class TestDecideMerge(unittest.TestCase):
    def test_insert_when_no_existing_row(self):
        self.assertIs(decide_merge(None, make_event()), MergeAction.INSERT)

    def test_delete_of_unknown_key_inserts_tombstone(self):
        action = decide_merge(None, make_event(operation="D"))
        self.assertIs(action, MergeAction.INSERT_TOMBSTONE)

    def test_newer_update_updates(self):
        row, _ = apply_event(None, make_event(offset_s=0, sequence=1))
        action = decide_merge(
            row, make_event(event_id="b", operation="U", offset_s=10, sequence=2)
        )
        self.assertIs(action, MergeAction.UPDATE)

    def test_older_update_is_stale(self):
        row, _ = apply_event(
            None, make_event(operation="U", offset_s=100, sequence=5)
        )
        action = decide_merge(
            row, make_event(event_id="b", operation="U", offset_s=50, sequence=4)
        )
        self.assertIs(action, MergeAction.SKIP_STALE)

    def test_same_event_replayed_is_duplicate(self):
        event = make_event()
        row, _ = apply_event(None, event)
        self.assertIs(decide_merge(row, event), MergeAction.SKIP_DUPLICATE)

    def test_delete_soft_deletes_and_keeps_payload(self):
        row, _ = apply_event(None, make_event(offset_s=0, sequence=1))
        deleted, action = apply_event(
            row, make_event(event_id="d", operation="D", offset_s=10, sequence=2)
        )
        self.assertIs(action, MergeAction.DELETE)
        self.assertTrue(deleted.is_deleted)
        self.assertEqual(deleted.payload["email"], PAYLOAD["email"])

    def test_stale_update_cannot_resurrect_deleted_row(self):
        row, _ = apply_event(None, make_event(offset_s=0, sequence=1))
        row, _ = apply_event(
            row, make_event(event_id="d", operation="D", offset_s=100, sequence=3)
        )
        row_after, action = apply_event(
            row, make_event(event_id="s", operation="U", offset_s=50, sequence=2)
        )
        self.assertIs(action, MergeAction.SKIP_STALE)
        self.assertTrue(row_after.is_deleted)

    def test_newer_create_after_delete_resurrects_legitimately(self):
        row, _ = apply_event(None, make_event(operation="D", offset_s=0, sequence=1))
        self.assertTrue(row.is_deleted)  # tombstone
        row, action = apply_event(
            row, make_event(event_id="c", operation="C", offset_s=100, sequence=2)
        )
        self.assertIs(action, MergeAction.UPDATE)
        self.assertFalse(row.is_deleted)

    def test_applying_same_event_twice_is_idempotent(self):
        event = make_event()
        row, _ = apply_event(None, event)
        row_again, action = apply_event(row, event)
        self.assertIs(action, MergeAction.SKIP_DUPLICATE)
        self.assertEqual(row_again.to_dict(), row.to_dict())


if __name__ == "__main__":
    unittest.main()
