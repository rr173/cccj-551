import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pysos
from pysos import _encode_record


def make_list(path, values):
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class WithdrawSpecTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="pysos-withdraw-")
        self.path = os.path.join(self.root, "playlist.sos")
        make_list(self.path, ["A", "B", "C", "D"])
        self.tx = pysos.TransactionalList(self.path)

    def tearDown(self):
        try:
            self.tx.close()
        except Exception:
            pass
        shutil.rmtree(self.root, ignore_errors=True)

    def test_basic_marker_order_and_old_new_views(self):
        old = self.tx.begin()
        admin = self.tx.begin()
        result = self.tx.withdraw(admin, 2)  # C by the admin view's position
        self.assertIs(result, pysos.WITHDRAWN)
        self.assertIs(pysos.WITHDRAWN, pysos.Withdrawn())
        self.assertIsNot(pysos.WITHDRAWN, None)

        # Length and positions/order are preserved.
        self.assertEqual(len(self.tx), 4)
        self.assertEqual(len(old), 4)
        self.assertEqual(self.tx.order if hasattr(self.tx, "order") else list(self.tx),
                         ["A", "B", pysos.WITHDRAWN, "D"])

        # Reads after confirmation see the tombstone in current and old views.
        new = self.tx.begin()
        self.assertIs(self.tx[2], pysos.WITHDRAWN)
        self.assertIs(new[2], pysos.WITHDRAWN)
        self.assertIs(old[2], pysos.WITHDRAWN)
        self.assertEqual(old[0:2], ["A", "B"])
        self.assertEqual(old[3], "D")
        self.assertEqual(new[:], ["A", "B", pysos.WITHDRAWN, "D"])
        old.cancel()
        new.cancel()
        admin.cancel()

    def test_session_method_and_negative_position(self):
        view = self.tx.begin()
        self.assertIs(view.withdraw(-2), pysos.WITHDRAWN)  # C
        self.assertIs(view[2], pysos.WITHDRAWN)
        self.assertIs(self.tx.retract(view, -2), pysos.WITHDRAWN)
        view.cancel()

    def test_target_follows_item_after_move(self):
        witness = self.tx.begin()
        reorder = self.tx.begin()
        reorder.move(0, 1, 4)  # move A to tail: [B,C,D,A]
        reorder.publish()

        # The old view still uses original positions; position 0 is A.
        admin = witness
        self.tx.withdraw(admin, 0)
        self.assertEqual(list(self.tx), ["B", "C", "D", pysos.WITHDRAWN])
        self.assertEqual(list(witness),
                         [pysos.WITHDRAWN, "B", "C", "D"])

        # Withdrawn item can still be moved.
        s = self.tx.begin()
        s.move(3, 4, 0)  # move tombstoned A from tail to head
        s.publish()
        self.assertEqual(list(self.tx),
                         [pysos.WITHDRAWN, "B", "C", "D"])
        newer = self.tx.begin()
        self.assertIs(newer[0], pysos.WITHDRAWN)
        self.assertEqual(newer[1:], ["B", "C", "D"])
        witness.cancel()
        newer.cancel()

    def test_equal_values_are_distinct_and_idempotent(self):
        self.tx.close()
        shutil.rmtree(self.path + ".txn", ignore_errors=True)
        make_list(self.path, ["X", "X", "Y"])
        self.tx = pysos.TransactionalList(self.path)

        v1 = self.tx.begin()
        v2 = self.tx.begin()
        self.tx.withdraw(v1, 0)
        self.tx.withdraw(v1, 0)  # same stable item, same result
        self.assertIs(self.tx.withdraw(v2, 0), pysos.WITHDRAWN)
        self.tx.withdraw(v2, 1)  # the other identical X

        self.assertEqual(list(self.tx),
                         [pysos.WITHDRAWN, pysos.WITHDRAWN, "Y"])
        self.assertEqual(self.tx.withdrawn_items, frozenset({0, 1}))

        # Reopen and repeat.
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(self.tx),
                         [pysos.WITHDRAWN, pysos.WITHDRAWN, "Y"])
        self.assertIs(self.tx.withdraw(self.tx.begin(), 1), pysos.WITHDRAWN)
        self.assertEqual(self.tx.withdrawn_items, frozenset({0, 1}))

    def test_correction_of_withdrawn_item_conflicts_whole_publish(self):
        editor = self.tx.begin()
        editor.set(2, "C-new")
        editor.set(0, "A-new")  # also stage a valid disjoint correction

        admin = self.tx.begin()
        self.tx.withdraw(admin, 2)  # C

        with self.assertRaises(pysos.ConflictError) as cm:
            editor.publish()
        err = cm.exception
        self.assertEqual(err.positions, (2,))
        self.assertEqual(err.withdrawn_positions, (2,))
        self.assertFalse(err.move)
        self.assertFalse(editor.ended)

        # Nothing from the failed combined publish was applied.
        self.assertEqual(list(self.tx), ["A", "B", pysos.WITHDRAWN, "D"])

        # Remove the forbidden correction; the remaining edit can publish.
        editor.unset(2)
        editor.publish()
        self.assertEqual(list(self.tx), ["A-new", "B", pysos.WITHDRAWN, "D"])
        admin.cancel()

    def test_move_only_withdrawn_item_succeeds(self):
        self.tx.withdraw(self.tx.begin(), 1)  # B
        s = self.tx.begin()
        s.move(1, 2, 4)  # move B(tombstone) to tail
        s.publish()
        self.assertEqual(list(self.tx), ["A", "C", "D", pysos.WITHDRAWN])

    def test_reopen_recovers_withdrawal_and_allows_continue(self):
        s = self.tx.begin()
        s.set(1, "B2")
        s.publish()
        self.tx.withdraw(self.tx.begin(), 2)  # C
        self.tx.vacuum()
        self.tx.close()

        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(self.tx), ["A", "B2", pysos.WITHDRAWN, "D"])
        self.tx.withdraw(self.tx.begin(), 2)
        s = self.tx.begin()
        s.set(0, "A2")
        s.move(0, 1, 4)
        s.publish()
        self.assertEqual(list(self.tx), ["B2", pysos.WITHDRAWN, "D", "A2"])
        self.tx.vacuum()
        self.tx.close()

        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(self.tx), ["B2", pysos.WITHDRAWN, "D", "A2"])

    def test_torn_withdraw_tail_is_ignored_but_confirmed_records_remain(self):
        self.tx.withdraw(self.tx.begin(), 1)  # B, confirmed seq 1
        self.tx.close()
        journal = self.path + ".txn/journal"

        # A partial second withdrawal of item 0 must not take effect.
        bad = _encode_record({"t": "withdraw", "seq": 2, "item": 0})
        with open(journal, "ab") as f:
            f.write(bad[: len(bad) // 2])

        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(self.tx), ["A", pysos.WITHDRAWN, "C", "D"])
        self.assertNotIn(0, self.tx.withdrawn_items)
        self.tx.close()

        # A complete but unacknowledged record is durable and therefore applies.
        with open(journal, "ab") as f:
            f.write(_encode_record({"t": "withdraw", "seq": 2, "item": 0}))
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(self.tx),
                         [pysos.WITHDRAWN, pysos.WITHDRAWN, "C", "D"])

    def test_vacuum_concurrent_with_withdrawal_and_publish(self):
        self.tx.close()
        shutil.rmtree(self.path + ".txn", ignore_errors=True)
        make_list(self.path, ["item-%02d" % i for i in range(12)])
        self.tx = pysos.TransactionalList(self.path)
        for i in range(12):
            s = self.tx.begin()
            s.set(i, "v%02d" % i)
            s.publish()

        copying = threading.Event()
        release = threading.Event()
        errors = []

        def progress(done, total):
            if done == 1:
                copying.set()
                if not release.wait(15):
                    errors.append("progress release timeout")

        def withdrawer():
            try:
                self.assertTrue(copying.wait(15))
                self.tx.withdraw(self.tx.begin(), 0)
            except Exception as exc:
                errors.append(exc)

        def publisher():
            try:
                self.assertTrue(copying.wait(15))
                s = self.tx.begin()
                s.set(10, "concurrent")
                s.publish()
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=withdrawer),
                   threading.Thread(target=publisher)]
        for t in threads:
            t.start()
        v = threading.Thread(target=lambda: self.tx.vacuum(progress=progress))
        v.start()
        for t in threads:
            t.join(20)
        release.set()
        v.join(30)
        for t in threads:
            self.assertFalse(t.is_alive())
        self.assertFalse(v.is_alive())
        self.assertEqual(errors, [])
        self.assertIs(self.tx[0], pysos.WITHDRAWN)
        self.assertEqual(self.tx[10], "concurrent")
        self.assertEqual(len(self.tx), 12)

        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertIs(self.tx[0], pysos.WITHDRAWN)
        self.assertEqual(self.tx[10], "concurrent")
        self.assertEqual(len(self.tx), 12)

    def test_vacuum_reclaims_withdrawn_only_pages_with_open_view(self):
        self.tx.close()
        shutil.rmtree(self.path + ".txn", ignore_errors=True)
        make_list(self.path, ["keep-small", "TARGET"])
        self.tx = pysos.TransactionalList(self.path)

        big1 = "1" * (8 * 1024 * 1024)
        big2 = "2" * (8 * 1024 * 1024)
        s = self.tx.begin()
        s.set(1, big1)
        s.publish()  # seg-1 contains a large target-only value
        old_view = self.tx.begin()  # pins seq 1 / seg-1
        s = self.tx.begin()
        s.set(1, big2)
        s.publish()  # seg-2 contains the newer large target-only value

        view = self.tx.begin()
        self.assertIs(view.withdraw(1), pysos.WITHDRAWN)

        txn_dir = self.path + ".txn"
        before_blocks = sum(os.stat(os.path.join(dp, f)).st_blocks
                            for dp, _, files in os.walk(txn_dir) for f in files)
        self.assertGreater(before_blocks, 10000)

        self.tx.vacuum()

        # The old view remains usable for the other item and sees tombstone.
        self.assertEqual(old_view[0], "keep-small")
        self.assertIs(old_view[1], pysos.WITHDRAWN)
        self.assertEqual(view[0], "keep-small")
        self.assertIs(view[1], pysos.WITHDRAWN)
        self.assertEqual(self.tx[0], "keep-small")
        self.assertIs(self.tx[1], pysos.WITHDRAWN)

        seg_files = [f for f in os.listdir(txn_dir)
                     if f.startswith("seg-") and f.endswith(".data")]
        self.assertEqual(seg_files, [f for f in seg_files if f.startswith("seg-vac-")])
        self.assertNotIn("seg-1.data", os.listdir(txn_dir))
        self.assertNotIn("seg-2.data", os.listdir(txn_dir))
        self.assertNotIn("seg-1", self.tx._fds)
        self.assertNotIn("seg-2", self.tx._fds)

        after_blocks = sum(os.stat(os.path.join(dp, f)).st_blocks
                           for dp, _, files in os.walk(txn_dir) for f in files)
        self.assertLess(after_blocks, 2000)  # only small journal/segment metadata

        deleted_open = []
        for fd_name in os.listdir("/proc/self/fd"):
            try:
                target = os.readlink("/proc/self/fd/" + fd_name)
            except OSError:
                continue
            if (self.root in target and "seg-" in target
                    and "(deleted)" in target):
                deleted_open.append(target)
        self.assertEqual(deleted_open, [])

        old_view.cancel()
        view.cancel()
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(self.tx[0], "keep-small")
        self.assertIs(self.tx[1], pysos.WITHDRAWN)

    def test_vacuum_migrates_pinned_ranges_in_shared_segments(self):
        self.tx.close()
        shutil.rmtree(self.path + ".txn", ignore_errors=True)
        make_list(self.path, ["TARGET", "KEEP", "OTHER"])
        self.tx = pysos.TransactionalList(self.path)

        # One segment batches the withdrawn target and a kept old value.
        s = self.tx.begin()
        s.set(0, "T" * 100_000)
        s.set(1, "KEEP-OLD")
        s.publish()
        old_view = self.tx.begin()   # pins the shared segment

        s = self.tx.begin()
        s.set(1, "KEEP-NEW")
        s.publish()

        admin = self.tx.begin()
        self.tx.withdraw(admin, 0)
        self.tx.vacuum()

        # The old snapshot's kept range was copied and its reference moved;
        # its withdrawn range is served as a tombstone.
        self.assertIs(old_view[0], pysos.WITHDRAWN)
        self.assertEqual(old_view[1], "KEEP-OLD")
        self.assertEqual(old_view[2], "OTHER")
        self.assertEqual(self.tx[1], "KEEP-NEW")
        self.assertIs(self.tx[0], pysos.WITHDRAWN)
        self.assertEqual(old_view[1], "KEEP-OLD")

        tx_segments = [name for name in self.tx._fds if name != "@base"]
        self.assertEqual(len(tx_segments), 1)
        self.assertTrue(tx_segments[0].startswith("seg-vac-"))

        old_view.cancel()
        admin.cancel()


if __name__ == "__main__":
    unittest.main(verbosity=2)
