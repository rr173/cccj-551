"""Named subscription (audit event stream) tests for TransactionalList.

Covers the two independent auditor endpoints that may go offline:

* first use of a subscription name starts after the currently published
  state; reopening the same name resumes at its last confirmed position;
* one successful publish yields exactly one stream record carrying the
  actually corrected items with their confirmed data, the full post-publish
  order when reordered, and reorder + correction in a single record;
* empty publishes, repeated withdrawals and conflicting publishes create no
  record; stable item ids never get confused by equal data or movement;
* reads never advance progress; confirmation is idempotent and monotonic and
  another subscription's credential cannot confirm a batch;
* after a withdrawal is confirmed, later catch-up reads redact that item's
  older corrections while preserving order, reorder and the other entries;
* vacuum frees disk space of history every auditor has confirmed while still
  serving history a slow/offline auditor owes, plus the current list and
  open edit views;
* confirmed confirmations survive a sudden exit, a partially written cursor
  never skips a record, and a partially persisted publish is invisible in
  both the list and the stream.
"""

import os
import shutil
import subprocess
import sys
import threading
import unittest

import pysos


WORKSPACE = os.path.dirname(os.path.abspath(__file__))
TEMP = os.path.join(WORKSPACE, "temp", "txn-subs")


def make_list(path, values):
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class SubscriptionTestBase(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP, exist_ok=True)
        self.path = os.path.join(TEMP, self._testMethodName + ".sos")
        self.txn_dir = self.path + ".txn"
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)
        make_list(self.path, ["A", "B", "C", "D", "E", "F"])
        self.tx = pysos.TransactionalList(self.path)

    def tearDown(self):
        self.tx.close()

    def correct(self, pos, value):
        s = self.tx.begin()
        s.set(pos, value)
        s.publish()

    def move_and_correct(self, start, end, gap, corrections):
        s = self.tx.begin()
        s.move(start, end, gap)
        for (pos, value) in corrections.items():
            s.set(pos, value)
        s.publish()

    def drain(self, name, limit=2):
        """Reads and confirms every available record; returns them all."""
        sub = self.tx.subscribe(name)
        seen = []
        while True:
            batch = sub.read(limit=limit)
            if not batch:
                break
            seen.extend(batch.records)
            sub.confirm(batch.token)
        return seen


class TestSubscriptionBasics(SubscriptionTestBase):

    def test_first_use_starts_after_currently_published_state(self):
        # some history exists before either auditor subscribes
        self.correct(0, "A-old")
        self.correct(0, "A-older2")
        sub = self.tx.subscribe("auditor")
        self.assertEqual(sub.cursor, self.tx._last_seq)
        # nothing to read: the pre-subscription history is not replayed
        self.assertEqual(list(sub.read()), [])
        # a publish made afterwards is the first record seen
        self.correct(1, "B1")
        batch = sub.read(limit=10)
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch[0]["type"], "put")
        self.assertEqual(batch[0]["corrections"], [{"item": 1, "value": "B1"}])

    def test_reopen_resumes_at_last_confirmed_position(self):
        sub = self.tx.subscribe("auditor")
        for i in range(5):
            self.correct(0, "A-%d" % i)
        first = sub.read(limit=2)
        self.assertEqual([r["seq"] for r in first], [1, 2])
        sub.confirm(first.token)
        self.assertEqual(sub.cursor, 2)

        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        sub = self.tx.subscribe("auditor")
        # resumes exactly where it confirmed, the first two are not replayed
        batch = sub.read(limit=10)
        self.assertEqual([r["seq"] for r in batch], [3, 4, 5])
        self.assertEqual(sub.cursor, 2)

    def test_two_independent_subscriptions_keep_separate_progress(self):
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")
        for i in range(4):
            self.correct(2, "C-%d" % i)
        # fast confirms everything, slow never confirms
        self.drain("fast", limit=2)
        self.assertEqual(self.tx.subscription_cursor("fast"), 4)
        self.assertEqual(self.tx.subscription_cursor("slow"), 0)

        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")
        self.assertEqual(list(fast.read()), [])          # caught up
        backlog = slow.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [1, 2, 3, 4])

    def test_records_follow_actual_commit_order(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        self.move_and_correct(0, 2, 6, {3: "D1"})
        self.correct(5, "F1")
        batch = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in batch], [1, 2, 3])

    def test_reading_does_not_advance_progress(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        for _ in range(3):
            batch = sub.read(limit=10)
            self.assertEqual(len(batch), 1)
            self.assertEqual(sub.cursor, 0)
        # still the same record after confirming
        sub.confirm(batch.token)
        self.assertEqual(sub.cursor, 1)
        self.assertEqual(list(sub.read()), [])


class TestRecordShape(SubscriptionTestBase):

    def test_publish_record_has_corrected_items_and_data(self):
        sub = self.tx.subscribe("auditor")
        s = self.tx.begin()
        s.set(0, "A1")
        s.set(2, "C1")
        s.publish()
        (record,) = sub.read().records
        self.assertEqual(record["type"], "put")
        self.assertEqual(record["seq"], 1)
        self.assertEqual(record["corrections"],
                         [{"item": 0, "value": "A1"},
                          {"item": 2, "value": "C1"}])
        # items not corrected are absent from the corrections
        self.assertEqual(record["order"], [0, 1, 2, 3, 4, 5])
        self.assertNotIn("moved", record)

    def test_reorder_and_correction_appear_in_one_record_with_full_order(self):
        sub = self.tx.subscribe("auditor")
        # move B,C (positions 1,2) between E,F while correcting C to C1
        self.move_and_correct(1, 3, 5, {2: "C1"})
        (record,) = sub.read().records
        # one single record carries both the reorder and the correction
        self.assertEqual(record["type"], "put")
        self.assertEqual(record["moved"], [1, 2])
        self.assertEqual(record["corrections"], [{"item": 2, "value": "C1"}])
        # the full order after publishing is visible in the same record
        self.assertEqual(record["order"], [0, 3, 4, 1, 2, 5])
        self.assertEqual(list(self.tx),
                         ["A", "D", "E", "B", "C1", "F"])

    def test_move_only_publish_records_moved_and_order(self):
        sub = self.tx.subscribe("auditor")
        s = self.tx.begin()
        s.move(4, 6, 0)
        s.publish()
        (record,) = sub.read().records
        self.assertEqual(record["corrections"], [])
        self.assertEqual(record["moved"], [4, 5])
        self.assertEqual(record["order"], [4, 5, 0, 1, 2, 3])

    def test_batch_boundary_never_splits_a_record(self):
        sub = self.tx.subscribe("auditor")
        for i in range(5):
            self.correct(0, "A-%d" % i)
        # limit larger than the backlog returns whole records only
        batches = []
        while True:
            batch = sub.read(limit=2)
            if not batch:
                break
            batches.append([r["seq"] for r in batch])
            sub.confirm(batch.token)
        self.assertEqual(batches, [[1, 2], [3, 4], [5]])
        # every record was delivered exactly once
        flat = [seq for batch in batches for seq in batch]
        self.assertEqual(flat, [1, 2, 3, 4, 5])

    def test_stable_item_identity_survives_equal_values_and_moves(self):
        self.tx.close()
        shutil.rmtree(self.txn_dir, ignore_errors=True)
        make_list(self.path, ["X", "X", "Y"])
        self.tx = pysos.TransactionalList(self.path)
        sub = self.tx.subscribe("auditor")

        s = self.tx.begin()
        s.set(0, "Z")     # first X (item 0)
        s.publish()
        s = self.tx.begin()
        s.move(0, 1, 3)   # move item 0 to the tail
        s.set(1, "Z")     # second X (item 1) -> same new value, other item
        s.publish()

        records = sub.read(limit=100).records
        self.assertEqual(records[0]["corrections"], [{"item": 0, "value": "Z"}])
        self.assertEqual(records[1]["corrections"], [{"item": 1, "value": "Z"}])
        self.assertEqual(records[1]["order"], [1, 2, 0])
        self.assertEqual(records[1]["moved"], [0])
        # the two equal-valued items remain distinct stable identities
        self.assertEqual([c["item"] for c in records[1]["corrections"]], [1])


class TestNonEvents(SubscriptionTestBase):

    def test_empty_publish_produces_no_record(self):
        sub = self.tx.subscribe("auditor")
        s = self.tx.begin()
        s.publish()                 # nothing staged
        s = self.tx.begin()
        s.move(0, 1, 3)
        s.unmove()
        s.publish()                 # staged then cleared: still empty
        self.assertEqual(list(sub.read()), [])

    def test_conflicting_publish_produces_no_record(self):
        sub = self.tx.subscribe("auditor")
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.set(2, "from-s1")
        s2.set(2, "from-s2")
        s1.publish()
        with self.assertRaises(pysos.ConflictError):
            s2.publish()
        s2.cancel()
        records = sub.read(limit=100).records
        self.assertEqual(len(records), 1)            # only s1's publish
        self.assertEqual(records[0]["corrections"],
                         [{"item": 2, "value": "from-s1"}])

    def test_first_withdrawal_is_a_record_repeated_is_not(self):
        sub = self.tx.subscribe("auditor")
        self.tx.withdraw(self.tx.begin(), 2)        # item C (id 2)
        self.tx.withdraw(self.tx.begin(), 2)        # idempotent repeat
        record = sub.read(limit=100).records
        self.assertEqual(len(record), 1)
        self.assertEqual(record[0]["type"], "withdraw")
        self.assertEqual(record[0]["item"], 2)
        self.assertEqual(record[0]["order"], [0, 1, 2, 3, 4, 5])

    def test_withdrawal_record_then_more_publishes_keep_order(self):
        sub = self.tx.subscribe("auditor")
        self.tx.withdraw(self.tx.begin(), 2)        # seq 1
        s = self.tx.begin()
        s.move(0, 1, 6)                             # move A to tail, seq 2
        s.publish()
        records = sub.read(limit=100).records
        self.assertEqual([r["type"] for r in records], ["withdraw", "put"])
        self.assertEqual(records[1]["order"], [1, 2, 3, 4, 5, 0])
        self.assertEqual(records[1]["moved"], [0])


class TestConfirmation(SubscriptionTestBase):

    def test_retry_same_confirmation_does_not_advance_again(self):
        sub = self.tx.subscribe("auditor")
        for i in range(3):
            self.correct(0, "A-%d" % i)
        batch = sub.read(limit=2)
        token = batch.token
        self.assertEqual(sub.confirm(token), 2)
        self.assertEqual(sub.confirm(token), 2)     # retry: no movement
        self.assertEqual(sub.confirm(token), 2)
        # remaining backlog still starts at seq 3
        self.assertEqual([r["seq"] for r in sub.read(limit=100)], [3])

    def test_older_confirmation_cannot_roll_backwards(self):
        sub = self.tx.subscribe("auditor")
        for i in range(4):
            self.correct(0, "A-%d" % i)
        first = sub.read(limit=2)
        second = self.tx.subscribe("auditor").read(limit=100)
        sub.confirm(second.token)                   # advance to 4
        self.assertEqual(sub.cursor, 4)
        sub.confirm(first.token)                    # stale: must not roll back
        self.assertEqual(sub.cursor, 4)

    def test_another_subscription_credential_is_rejected(self):
        a = self.tx.subscribe("alpha")
        b = self.tx.subscribe("beta")
        self.correct(0, "A1")
        token_a = a.read().token
        token_b = b.read().token
        with self.assertRaises(pysos.InvalidBatchError):
            a.confirm(token_b)
        with self.assertRaises(pysos.InvalidBatchError):
            b.confirm(token_a)
        # neither cursor moved through the rejected cross-confirmation
        self.assertEqual(a.cursor, 0)
        self.assertEqual(b.cursor, 0)
        # their own credentials still work
        self.assertEqual(a.confirm(token_a), 1)
        self.assertEqual(b.confirm(token_b), 1)

    def test_malformed_credential_is_rejected(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        sub.read()
        for bad in ("", "nope", "auditor|not-a-number|deadbeef",
                    "other|1|deadbeef", None, 123):
            with self.assertRaises(pysos.InvalidBatchError):
                sub.confirm(bad)

    def test_empty_batch_confirmation_is_idempotent(self):
        sub = self.tx.subscribe("auditor")
        empty = sub.read()
        self.assertTrue(empty.empty)
        self.assertEqual(empty.end_seq, 0)
        sub.confirm(empty.token)
        self.assertEqual(sub.cursor, 0)


class TestWithdrawalRedaction(SubscriptionTestBase):

    def test_old_corrections_redacted_after_withdrawal_confirmed(self):
        sub = self.tx.subscribe("auditor")
        self.correct(2, "C1")                        # seq 1, item 2
        self.correct(2, "C2")                        # seq 2, item 2
        self.tx.withdraw(self.tx.begin(), 2)        # seq 3, item 2 withdrawn
        # another item in the same era keeps its data
        s = self.tx.begin()
        s.move(0, 1, 6)
        s.set(1, "B2")
        s.publish()                                 # seq 4

        # auditor confirms everything up to and including the withdrawal
        batch = sub.read(limit=100)
        sub.confirm(batch.token)
        self.assertEqual(sub.cursor, 4)

        # rewind to re-process older history (a second audit pass): the
        # confirmed withdrawal must now redact item 2's old corrections
        self.tx._write_cursor("auditor", 0,
                              self.tx._confirmed_withdrawn["auditor"])
        self.tx._subscriptions["auditor"] = 0
        records = sub.read(limit=100).records
        put_records = [r for r in records if r["type"] == "put"]
        seq1, seq2, seq4 = put_records
        self.assertEqual(seq1["corrections"],
                         [{"item": 2, "withdrawn": True}])
        self.assertEqual(seq2["corrections"],
                         [{"item": 2, "withdrawn": True}])
        # seq4's other item keeps its content; order/reorder preserved
        self.assertEqual(seq4["corrections"], [{"item": 1, "value": "B2"}])
        self.assertEqual(seq4["moved"], [0])
        self.assertEqual(seq4["order"], [1, 2, 3, 4, 5, 0])
        # the withdrawal record itself is still delivered intact
        withdrawal = [r for r in records if r["type"] == "withdraw"]
        self.assertEqual(len(withdrawal), 1)
        self.assertEqual(withdrawal[0]["item"], 2)

    def test_unconfirmed_withdrawal_does_not_redact_yet(self):
        sub = self.tx.subscribe("auditor")
        self.correct(2, "C1")                        # seq 1
        self.tx.withdraw(self.tx.begin(), 2)        # seq 2, not confirmed
        records = sub.read(limit=100).records
        self.assertEqual(records[0]["corrections"],
                         [{"item": 2, "value": "C1"}])

    def test_redaction_persists_across_reopen(self):
        sub = self.tx.subscribe("auditor")
        self.correct(2, "C1")                        # seq 1
        self.tx.withdraw(self.tx.begin(), 2)        # seq 2
        sub.confirm(sub.read(limit=100).token)      # confirms withdrawal
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        # a re-processing pass after restart
        sub = self.tx.subscribe("auditor")
        self.tx._write_cursor("auditor", 0,
                              self.tx._confirmed_withdrawn["auditor"])
        self.tx._subscriptions["auditor"] = 0
        records = sub.read(limit=100).records
        self.assertEqual(records[0]["corrections"],
                         [{"item": 2, "withdrawn": True}])


class TestVacuumRetention(SubscriptionTestBase):

    def _txn_blocks(self):
        total = 0
        for dp, _dirs, files in os.walk(self.txn_dir):
            for fname in files:
                total += os.stat(os.path.join(dp, fname)).st_blocks
        return total

    def test_vacuum_keeps_slow_subscriber_history_frees_confirmed_part(self):
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")

        big = "Z" * (64 * 1024)
        # round 1-3: large corrections, both auditors will differ in confirm
        for r in range(3):
            self.correct(0, big + "-r%d" % r)
        # fast confirms all three; slow confirms only the first
        f_batch = fast.read(limit=100)
        self.assertEqual(len(f_batch), 3)
        fast.confirm(f_batch.token)
        s_first = slow.read(limit=1)
        self.assertEqual([r["seq"] for r in s_first], [1])
        slow.confirm(s_first.token)

        blocks_before = self._txn_blocks()
        self.tx.vacuum()
        blocks_after = self._txn_blocks()

        # history every subscription confirmed (seq <= 1, the common floor)
        # had its exclusively-used old data released; the slow auditor still
        # owes seq 2..3 so those stream records remain readable
        self.assertLess(blocks_after, blocks_before)

        # the current list stays fully readable
        self.assertEqual(self.tx[0], big + "-r2")

        # slow auditor still obtains its unconfirmed history after vacuum
        slow = self.tx.subscribe("slow")
        backlog = slow.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [2, 3])
        self.assertEqual(backlog[0]["corrections"][0]["value"], big + "-r1")
        self.assertEqual(backlog[1]["corrections"][0]["value"], big + "-r2")

        # fast auditor is fully caught up
        self.assertEqual(list(fast.read()), [])

    def test_vacuum_preserves_open_edit_view_and_unread_stream(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        view = self.tx.begin()                      # open snapshot view
        self.correct(0, "A2")
        self.tx.vacuum()
        # open view still reads its own snapshot value
        self.assertEqual(view[0], "A1")
        # current list reads the newest value
        self.assertEqual(self.tx[0], "A2")
        # the unconfirmed stream is still complete and ordered
        records = sub.read(limit=100).records
        self.assertEqual([r["seq"] for r in records], [1, 2])
        view.cancel()

    def test_confirmed_history_disk_blocks_released_while_slow_owes_more(self):
        # Real disk-block accounting (st_blocks), mirroring the requirement
        # that the next vacuum frees the space of history BOTH auditors
        # confirmed, even while a subscriber stays offline with newer
        # unconfirmed work that must itself remain readable.
        self.tx.close()
        shutil.rmtree(self.txn_dir, ignore_errors=True)
        make_list(self.path, ["keep-small", "TARGET", "OTHER"])
        self.tx = pysos.TransactionalList(self.path)
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")

        big1 = "1" * (4 * 1024 * 1024)
        big2 = "2" * (4 * 1024 * 1024)
        self.correct(1, big1)                     # seq 1
        self.correct(1, big2)                     # seq 2
        # both confirm seq 1 (the common floor); only fast reaches seq 2
        slow.confirm(slow.read(limit=1).token)
        fast.confirm(fast.read(limit=100).token)
        self.assertEqual(slow.cursor, 1)
        self.assertEqual(fast.cursor, 2)

        blocks_before = self._txn_blocks()
        self.tx.vacuum()
        blocks_after = self._txn_blocks()

        # the 4 MiB of the seq-1-only value (confirmed by every subscription)
        # is released; the seq-2 value, still owed by slow, is retained
        self.assertLessEqual(blocks_after, blocks_before - 7000)
        self.assertGreaterEqual(blocks_after, 7000)

        # current list and an open edit view stay readable
        self.assertEqual(self.tx[1], big2)
        view = self.tx.begin()
        self.assertEqual(view[0], "keep-small")
        view.cancel()

        # fast is caught up; slow still obtains its unconfirmed seq 2 with
        # its full data, ordering intact, after the vacuum
        self.assertEqual(list(fast.read()), [])
        slow = self.tx.subscribe("slow")
        backlog = slow.read(limit=100).records
        self.assertEqual([r["seq"] for r in backlog], [2])
        self.assertEqual(backlog[0]["corrections"],
                         [{"item": 1, "value": big2}])

    def test_reopen_after_vacuum_resumes_each_auditor(self):
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")
        for i in range(4):
            self.correct(1, "B-%d" % i)
        fast.confirm(fast.read(limit=100).token)
        slow.confirm(slow.read(limit=2).token)     # confirms seq 1,2
        self.tx.vacuum()
        self.tx.close()

        self.tx = pysos.TransactionalList(self.path)
        fast = self.tx.subscribe("fast")
        slow = self.tx.subscribe("slow")
        self.assertEqual(list(fast.read()), [])
        backlog = slow.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [3, 4])

    def test_vacuum_with_no_subscriptions_compacts_whole_stream(self):
        sub = self.tx.subscribe("temp")
        self.correct(0, "A1")
        self.correct(0, "A2")
        sub.confirm(sub.read(limit=100).token)
        self.tx.close()
        # the auditor is gone for good: its durable cursor is removed, so a
        # vacuum afterwards must be free to compact the whole event stream
        shutil.rmtree(os.path.join(self.txn_dir, "subs"))
        self.tx = pysos.TransactionalList(self.path)
        self.tx.vacuum()
        stream_path = os.path.join(self.txn_dir, "stream")
        with open(stream_path, "rb") as fh:
            lines = [ln for ln in fh.read().splitlines() if ln]
        # header + base marker only: all event records were compacted
        self.assertEqual(len(lines), 2)
        # a new subscription established before the next publish sees it,
        # and publishing continues to work normally after the full compaction
        fresh = self.tx.subscribe("fresh")
        self.correct(0, "A3")
        (record,) = fresh.read().records
        self.assertEqual(record["corrections"], [{"item": 0, "value": "A3"}])


class TestConcurrentVacuum(SubscriptionTestBase):

    def test_publish_and_confirm_continue_during_vacuum(self):
        make_list(self.path, ["v-%d" % i for i in range(16)])
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        sub = self.tx.subscribe("auditor")

        for i in range(6):
            self.correct(i, "pre-%d" % i)

        copying = threading.Event()
        release = threading.Event()
        errors = []

        def progress(done, total):
            if done == 1:
                copying.set()
                release.wait(10)

        def worker():
            try:
                copying.wait(10)
                # a normal publish completes while the vacuum copy runs
                s = self.tx.begin()
                s.set(8, "concurrent")
                s.move(0, 2, 16)
                s.publish()
            except Exception as exc:               # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=worker)
        t.start()
        v = threading.Thread(target=lambda: self.tx.vacuum(progress=progress))
        v.start()
        self.assertTrue(copying.wait(10))
        t.join(20)
        release.set()
        v.join(30)
        self.assertFalse(t.is_alive())
        self.assertFalse(v.is_alive())
        self.assertEqual(errors, [])
        self.assertIn("concurrent", list(self.tx))

        # after the vacuum, the auditor confirms the whole backlog; the mid-
        # vacuum publish is present and nothing was lost or duplicated
        batch = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in batch.records],
                         list(range(1, 8)))
        sub.confirm(batch.token)
        self.assertEqual(sub.cursor, 7)
        self.assertEqual(list(sub.read()), [])


class TestCrashRecovery(SubscriptionTestBase):

    def run_child(self, code):
        child = "import sys\nsys.path.insert(0, %r)\n" % WORKSPACE + code
        subprocess.run([sys.executable, "-I", "-c", child, self.path],
                       check=True)

    def test_confirmed_confirmation_survives_sudden_exit(self):
        child = """
import os, sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
sub = tx.subscribe("auditor")
for i in range(5):
    s = tx.begin(); s.set(0, "A-%d" % i); s.publish()
batch = sub.read(limit=3)
assert [r["seq"] for r in batch] == [1, 2, 3], batch.records
sub.confirm(batch.token)
assert sub.cursor == 3
os._exit(0)   # sudden exit, no close()
"""
        self.run_child(child)
        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        self.assertEqual(sub.cursor, 3)
        backlog = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [4, 5])

    def test_torn_cursor_file_never_skips_records(self):
        sub = self.tx.subscribe("auditor")
        for i in range(4):
            self.correct(0, "A-%d" % i)
        sub.confirm(sub.read(limit=100).token)
        self.assertEqual(sub.cursor, 4)
        self.tx.close()

        cursor_path = os.path.join(self.txn_dir, "subs", "auditor")
        # a partially written replacement cursor: unparseable, must mean 0
        with open(cursor_path, "wb") as fh:
            fh.write(b'{"seq": 4, "withdraw')
        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        self.assertEqual(sub.cursor, 0)
        # no record is skipped: the whole backlog is delivered again
        self.assertEqual([r["seq"] for r in sub.read(limit=100)],
                         [1, 2, 3, 4])
        tx.close()

    def test_partial_publish_invisible_in_list_and_stream(self):
        from pysos import _encode_record
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")                       # seq 1 fully durable
        sub.confirm(sub.read(limit=100).token)     # auditor is now at seq 1
        self.tx.close()

        journal = os.path.join(self.txn_dir, "journal")
        # a publish that only half-reached the journal: must never take effect
        record = {"t": "put", "seq": 2,
                  "order": [5, 4, 3, 2, 1, 0], "values": {}}
        line = _encode_record(record)
        with open(journal, "ab") as fh:
            fh.write(line[: len(line) // 2])

        tx = pysos.TransactionalList(self.path)
        self.assertEqual(tx[0], "A1")
        sub = tx.subscribe("auditor")
        self.assertEqual(sub.cursor, 1)
        # the torn publish created no stream record: nothing to catch up yet
        self.assertEqual(list(sub.read()), [])
        # editing, reading and confirming continue normally after recovery
        s = tx.begin()
        s.set(5, "F2")
        s.publish()
        batch = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in batch], [2])
        sub.confirm(batch.token)
        tx.close()

    def test_complete_unconfirmed_publish_appears_whole(self):
        from pysos import _encode_record
        self.tx.subscribe("auditor")
        self.correct(0, "A1")                       # seq 1
        self.tx.close()

        journal = os.path.join(self.txn_dir, "journal")
        # fully persisted but its success return was lost: it may appear,
        # and when it does it must be one whole stream record, never partial
        record = {"t": "put", "seq": 2,
                  "order": [5, 4, 3, 2, 1, 0], "values": {}}
        with open(journal, "ab") as fh:
            fh.write(_encode_record(record))
        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        records = sub.read(limit=100).records
        self.assertEqual([r["seq"] for r in records], [1, 2])
        self.assertEqual(records[1]["order"], [5, 4, 3, 2, 1, 0])
        tx.close()

    def test_stream_rebuilt_from_journal_after_lost_tail(self):
        # crash between the journal fsync and the stream fsync: on reopen the
        # missing stream event is reconstructed whole from the journal
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        self.correct(1, "B1")
        self.tx.close()
        stream = os.path.join(self.txn_dir, "stream")
        # drop the second stream line, keeping a valid first event
        with open(stream, "rb") as fh:
            content = fh.read()
        first_nl = content.index(b"\n", content.index(b"\n") + 1)
        with open(stream, "wb") as fh:
            fh.write(content[: first_nl + 1])

        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        records = sub.read(limit=100).records
        self.assertEqual([r["seq"] for r in records], [1, 2])
        self.assertEqual(records[1]["corrections"],
                         [{"item": 1, "value": "B1"}])
        tx.close()

    def test_sudden_exit_after_confirm_keeps_cursor_and_stream(self):
        # a real process crash after a returned-success confirmation: the
        # cursor stays valid and every stream record remains recoverable
        child = """
import os, sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
sub = tx.subscribe("auditor")
for i in range(6):
    s = tx.begin(); s.set(i % 3, "v%d" % i); s.publish()
b = sub.read(limit=4)
sub.confirm(b.token)
assert sub.cursor == 4
os._exit(0)
"""
        self.run_child(child)
        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        self.assertEqual(sub.cursor, 4)
        backlog = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [5, 6])
        tx.close()

    def test_sudden_exit_during_vacuum_keeps_unconfirmed_history(self):
        # confirm part of the history, then crash in the middle of vacuum;
        # the slow auditor's unconfirmed records must not be lost
        child_setup = """
import sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
sub = tx.subscribe("auditor")
for i in range(6):
    s = tx.begin(); s.set(0, "A%d" % i); s.publish()
sub.confirm(sub.read(limit=3).token)
tx.close()
"""
        self.run_child(child_setup)

        child_crash = """
import os, sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
def stop(done, total):
    os._exit(0)
tx.vacuum(progress=stop)
"""
        self.run_child(child_crash)

        tx = pysos.TransactionalList(self.path)
        sub = tx.subscribe("auditor")
        self.assertEqual(sub.cursor, 3)
        backlog = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in backlog], [4, 5, 6])
        # a completed vacuum afterwards still works and keeps the backlog
        tx.vacuum()
        self.assertEqual([r["seq"] for r in sub.read(limit=100)], [4, 5, 6])
        tx.close()

    def test_recovery_allows_full_lifecycle_to_continue(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        self.tx.withdraw(self.tx.begin(), 3)
        sub.confirm(sub.read(limit=100).token)
        self.tx.close()

        tx = pysos.TransactionalList(self.path)
        # publish, catch up, confirm and vacuum all keep working after reopen
        s = tx.begin()
        s.set(1, "B2")
        s.publish()
        sub = tx.subscribe("auditor")
        batch = sub.read(limit=100)
        self.assertEqual([r["seq"] for r in batch], [3])
        sub.confirm(batch.token)
        tx.vacuum()
        self.assertEqual(tx[1], "B2")
        self.assertIs(tx[3], pysos.WITHDRAWN)
        tx.close()


class TestSubscriptionApi(SubscriptionTestBase):

    def test_invalid_names_rejected(self):
        for bad in ("", "a/b", "..", ".", "x\\y", "a\0b", 123, None):
            with self.assertRaises(ValueError):
                self.tx.subscribe(bad)

    def test_unknown_subscription_operations_raise_keyerror(self):
        with self.assertRaises(KeyError):
            self.tx.read_subscription("ghost")
        with self.assertRaises(KeyError):
            self.tx.confirm_subscription("ghost", "whatever|1|x")
        with self.assertRaises(KeyError):
            self.tx.subscription_cursor("ghost")

    def test_limit_validation(self):
        sub = self.tx.subscribe("auditor")
        for bad in (0, -1, "x", True):
            with self.assertRaises(ValueError):
                sub.read(limit=bad)

    def test_handle_api_batch_confirm_and_context_manager(self):
        with self.tx.subscribe("handled") as sub:
            self.correct(0, "A1")
            batch = sub.fetch()
            self.assertEqual(len(batch), 1)
            batch.confirm()                  # routes through the store
            self.assertEqual(sub.cursor, 1)
            self.assertEqual(sub.ack, sub.confirm)
        # aliases open the same durable subscription
        again = self.tx.open_subscription("handled")
        self.assertEqual(again.cursor, 1)
        self.assertEqual(list(again.catch_up()), [])

    def test_batch_container_semantics(self):
        sub = self.tx.subscribe("auditor")
        self.correct(0, "A1")
        batch = sub.read()
        self.assertEqual(len(batch), 1)
        self.assertTrue(batch)
        self.assertEqual(batch[0], batch.records[0])
        self.assertEqual(list(batch), batch.records)
        self.assertEqual(batch.start_seq, 0)
        self.assertEqual(batch.end_seq, 1)
        sub.confirm(batch.token)
        empty = sub.read()
        self.assertEqual(len(empty), 0)
        self.assertFalse(empty)
        self.assertEqual(empty.start_seq, 1)
        self.assertEqual(empty.end_seq, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
