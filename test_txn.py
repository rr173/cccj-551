import os
import shutil
import unittest

import pysos


TEMP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "temp", "txn")


def make_list(path, values):
    """Creates a plain pySOS list file with the given values."""
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class TestTransactionalList(unittest.TestCase):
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

    def current(self):
        return list(self.tx)

    def reset_playlist(self, values):
        """Recreates the playlist from scratch, discarding all history."""
        self.tx.close()
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)
        make_list(self.path, values)
        self.tx = pysos.TransactionalList(self.path)

    # ------------------------------------------------------------------
    # read view
    # ------------------------------------------------------------------

    def test_read_view(self):
        s = self.tx.begin()
        self.assertEqual(len(s), 6)
        self.assertEqual(s[0], "A")
        self.assertEqual(s[5], "F")
        self.assertEqual(s[-1], "F")
        self.assertEqual(s[-6], "A")
        self.assertEqual(s[1:3], ["B", "C"])
        self.assertEqual(s[::2], ["A", "C", "E"])
        self.assertEqual(s[4:1:-1], ["E", "D", "C"])
        self.assertEqual(list(s), ["A", "B", "C", "D", "E", "F"])
        self.assertEqual(list(s)[2], s[2])
        with self.assertRaises(IndexError):
            s[6]
        with self.assertRaises(IndexError):
            s[-7]
        s.cancel()

    def test_snapshot_isolation(self):
        old = self.tx.begin()
        s = self.tx.begin()
        s.move(0, 2, 6)
        s.set(0, "A2")
        s.publish()
        # the old session keeps its view as of begin()
        self.assertEqual(list(old), ["A", "B", "C", "D", "E", "F"])
        # a new session sees the complete published result at once
        new = self.tx.begin()
        self.assertEqual(list(new), ["C", "D", "E", "F", "A2", "B"])
        self.assertEqual(self.current(), ["C", "D", "E", "F", "A2", "B"])
        old.cancel()
        new.cancel()

    # ------------------------------------------------------------------
    # reorder
    # ------------------------------------------------------------------

    def test_move_only(self):
        s = self.tx.begin()
        s.move(1, 3, 5)   # move B,C to between E,F
        s.publish()
        self.assertEqual(self.current(), ["A", "D", "E", "B", "C", "F"])

    def test_move_segment_to_head_and_tail(self):
        s = self.tx.begin()
        s.move(4, 6, 0)   # move E,F to the head
        s.publish()
        self.assertEqual(self.current(), ["E", "F", "A", "B", "C", "D"])
        s = self.tx.begin()
        s.move(0, 2, 6)   # move them back to the tail
        s.publish()
        self.assertEqual(self.current(), ["A", "B", "C", "D", "E", "F"])

    def test_move_boundaries(self):
        # segment at the head, gap at the tail
        s = self.tx.begin()
        s.move(0, 2, 6)
        s.publish()
        self.assertEqual(self.current(), ["C", "D", "E", "F", "A", "B"])
        # segment at the tail, gap at the head
        s = self.tx.begin()
        s.move(4, 6, 0)
        s.publish()
        self.assertEqual(self.current(), ["A", "B", "C", "D", "E", "F"])
        # swap two items via a move
        s = self.tx.begin()
        s.move(0, 1, 2)
        s.publish()
        self.assertEqual(self.current(), ["B", "A", "C", "D", "E", "F"])

    def test_move_staging_validation(self):
        s = self.tx.begin()
        with self.assertRaises(ValueError):
            s.move(2, 2, 5)      # empty interval
        with self.assertRaises(ValueError):
            s.move(3, 2, 5)      # empty interval
        with self.assertRaises(ValueError):
            s.move(0, 3, 2)      # gap inside the interval
        with self.assertRaises(ValueError):
            s.move(0, 3, 0)      # gap right before the interval
        with self.assertRaises(ValueError):
            s.move(0, 3, 3)      # gap right after the interval
        with self.assertRaises(ValueError):
            s.move(0, 3, 7)      # gap out of range
        with self.assertRaises(ValueError):
            s.move(0, 7, 4)      # interval out of range
        s.move(0, 3, 4)          # one item in between: ok
        s.move(0, 3, 6)          # adjacent to the tail: ok
        s.unmove()
        s.move(1, 2, 0)          # adjacent to the head: ok
        s.cancel()

    # ------------------------------------------------------------------
    # data corrections
    # ------------------------------------------------------------------

    def test_correction_only(self):
        s = self.tx.begin()
        s.set(2, "C2")
        s[4] = "E2"              # __setitem__ stages a correction too
        s.set(-1, "F2")          # negative positions are allowed
        s.publish()
        self.assertEqual(self.current(), ["A", "B", "C2", "D", "E2", "F2"])

    def test_correction_requires_storable_value(self):
        s = self.tx.begin()
        with self.assertRaises(TypeError):
            s.set(0, object())
        s.set(0, {"json": ["able", 123, None, True]})
        s.publish()
        self.assertEqual(self.tx[0], {"json": ["able", 123, None, True]})

    def test_correction_replacement_and_unset(self):
        s = self.tx.begin()
        s.set(0, "first")
        s.set(0, "second")   # at most one correction per position
        s.set(1, "B2")
        s.unset(1)
        s.unset(3)           # not staged: no-op
        s.publish()
        self.assertEqual(self.current(), ["second", "B", "C", "D", "E", "F"])

    def test_correction_conflict(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.set(2, "from s1")
        s2.set(2, "from s2")
        s1.publish()
        with self.assertRaises(pysos.ConflictError) as ctx:
            s2.publish()
        self.assertEqual(ctx.exception.positions, (2,))
        self.assertFalse(ctx.exception.move)
        # the failed publish applied nothing and the session is still open
        self.assertEqual(self.tx[2], "from s1")
        self.assertFalse(s2.ended)
        s2.set(3, "D2")      # re-stage on a non-conflicting item
        s2.unset(2)
        s2.publish()
        self.assertEqual(self.current(), ["A", "B", "from s1", "D2", "E", "F"])

    def test_correction_back_to_original_still_counts(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.set(2, "C")       # corrected back to the original value
        s1.publish()
        s2.set(2, "C2")
        with self.assertRaises(pysos.ConflictError):
            s2.publish()
        s2.cancel()

    def test_same_value_different_items_are_distinct(self):
        self.reset_playlist(["X", "X"])
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.set(0, "Y")
        s1.publish()
        s2.set(1, "Z")       # same original value, different item: no conflict
        s2.publish()
        self.assertEqual(self.current(), ["Y", "Z"])

    # ------------------------------------------------------------------
    # combined publishes
    # ------------------------------------------------------------------

    def test_spec_example_both_orders(self):
        # [A,B,C,D,E,F]: move B,C to between E,F while another session
        # corrects the data of the original third item C to C1.
        for reorder_first in (False, True):
            self.reset_playlist(["A", "B", "C", "D", "E", "F"])
            witness = self.tx.begin()   # keeps the original view
            reorder = self.tx.begin()
            reorder.move(1, 3, 5)
            correct = self.tx.begin()
            correct.set(2, "C1")
            if reorder_first:
                reorder.publish()
                correct.publish()
            else:
                correct.publish()
                reorder.publish()
            self.assertEqual(self.current(), ["A", "D", "E", "B", "C1", "F"])
            self.assertEqual(list(witness), ["A", "B", "C", "D", "E", "F"])
            witness.cancel()

    def test_correction_follows_moved_item(self):
        s = self.tx.begin()
        s.move(0, 2, 6)      # A,B to the tail
        s.publish()
        s = self.tx.begin()
        self.assertEqual(list(s), ["C", "D", "E", "F", "A", "B"])
        s.set(4, "A2")       # correct A at its new position
        s.publish()
        self.assertEqual(self.current(), ["C", "D", "E", "F", "A2", "B"])

    def test_move_does_not_overwrite_confirmed_data(self):
        s = self.tx.begin()
        s.set(0, "A2")
        s.publish()
        s = self.tx.begin()
        s.move(0, 1, 3)      # move A2 elsewhere: its data comes along
        s.publish()
        self.assertEqual(self.current(), ["B", "C", "A2", "D", "E", "F"])

    def test_move_conflict_when_neighbours_split(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(1, 3, 0)     # move B,C to the head
        s2.move(0, 1, 6)     # move A to the tail: splits A from B,C
        s2.publish()
        with self.assertRaises(pysos.ConflictError) as ctx:
            s1.publish()
        self.assertTrue(ctx.exception.move)
        self.assertEqual(ctx.exception.positions, ())
        self.assertEqual(self.current(), ["B", "C", "D", "E", "F", "A"])
        s1.cancel()

    def test_move_conflict_when_gap_neighbours_split(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(0, 1, 4)     # move A to between D and E
        s2.move(3, 4, 6)     # move D to the tail: splits the D,E gap
        s2.publish()
        self.assertEqual(self.current(), ["A", "B", "C", "E", "F", "D"])
        with self.assertRaises(pysos.ConflictError) as ctx:
            s1.publish()
        self.assertTrue(ctx.exception.move)
        s1.cancel()

    def test_move_conflict_at_boundaries(self):
        # the moved segment was at the head: it must still be at the head
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(0, 2, 4)     # move A,B to between D,E
        s2.move(0, 1, 3)     # move A elsewhere: head boundary changed
        s2.publish()
        with self.assertRaises(pysos.ConflictError):
            s1.publish()
        s1.cancel()
        # the target gap was the tail: the last item must still be last
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(0, 1, 6)     # move A to the tail
        s2.move(5, 6, 0)     # move F to the head: tail boundary changed
        s2.publish()
        with self.assertRaises(pysos.ConflictError):
            s1.publish()
        s1.cancel()

    def test_data_change_does_not_invalidate_move(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(1, 3, 5)
        s2.set(2, "C2")      # touches an item inside the moved segment
        s2.set(4, "E2")      # touches a neighbour of the target gap
        s2.publish()
        s1.publish()         # data changes do not invalidate the reorder
        self.assertEqual(self.current(), ["A", "D", "E2", "B", "C2", "F"])

    def test_atomicity_of_combined_publish(self):
        s1 = self.tx.begin()
        s2 = self.tx.begin()
        s1.move(1, 3, 5)
        s1.set(0, "A2")
        s2.set(0, "A-conflicting")
        s2.publish()
        with self.assertRaises(pysos.ConflictError) as ctx:
            s1.publish()
        self.assertTrue(ctx.exception.positions)
        self.assertFalse(ctx.exception.move)
        # neither the reorder nor the correction of s1 took effect
        self.assertEqual(self.current(), ["A-conflicting", "B", "C", "D", "E", "F"])
        s1.cancel()

    # ------------------------------------------------------------------
    # session lifecycle
    # ------------------------------------------------------------------

    def test_session_ends_after_publish_or_cancel(self):
        s = self.tx.begin()
        s.publish()          # empty publish: no-op, still ends the session
        self.assertTrue(s.ended)
        with self.assertRaises(pysos.SessionEndedError):
            s[0]
        with self.assertRaises(pysos.SessionEndedError):
            s.move(0, 1, 2)
        with self.assertRaises(pysos.SessionEndedError):
            s.set(0, "x")
        with self.assertRaises(pysos.SessionEndedError):
            s.publish()
        s.cancel()           # cancelling an ended session is a no-op

        s = self.tx.begin()
        s.set(0, "discarded")
        s.cancel()
        self.assertTrue(s.ended)
        with self.assertRaises(pysos.SessionEndedError):
            s[0]
        self.assertEqual(self.tx[0], "A")

    def test_session_context_manager(self):
        with self.tx.begin() as s:
            s.set(0, "discarded")
        self.assertTrue(s.ended)
        self.assertEqual(self.tx[0], "A")
        with self.tx.begin() as s:
            s.set(0, "kept")
            s.publish()
        self.assertEqual(self.tx[0], "kept")

    def test_clear_staging(self):
        s = self.tx.begin()
        s.move(0, 2, 6)
        s.set(0, "A2")
        s.clear_staging()
        s.publish()          # nothing staged: no-op
        self.assertEqual(self.current(), ["A", "B", "C", "D", "E", "F"])

    # ------------------------------------------------------------------
    # persistence & interop
    # ------------------------------------------------------------------

    def test_reopen_keeps_confirmed_publishes(self):
        s = self.tx.begin()
        s.move(1, 3, 5)
        s.set(2, "C1")
        s.publish()
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(self.current(), ["A", "D", "E", "B", "C1", "F"])
        # and editing can continue
        s = self.tx.begin()
        s.move(0, 1, 6)
        s.publish()
        self.assertEqual(self.current(), ["D", "E", "B", "C1", "F", "A"])

    def test_base_file_is_untouched_and_plain_list_still_works(self):
        s = self.tx.begin()
        s.move(0, 2, 6)
        s.set(0, "A2")
        s.publish()
        # the original pySOS list file is not modified by transactional edits
        plain = pysos.List(self.path)
        self.assertEqual(list(plain), ["A", "B", "C", "D", "E", "F"])
        plain.close()

    def test_load_still_detects_plain_list(self):
        db = pysos.load(self.path)
        self.assertIsInstance(db, pysos.List)
        self.assertEqual(list(db), ["A", "B", "C", "D", "E", "F"])
        db.close()

    def test_non_list_file_rejected(self):
        dict_path = self.path + ".dict"
        db = pysos.Dict(dict_path)
        db.clear()
        db["key"] = "value"
        db.close()
        with self.assertRaises(ValueError):
            pysos.TransactionalList(dict_path)
        os.unlink(dict_path)

    # ------------------------------------------------------------------
    # vacuum
    # ------------------------------------------------------------------

    def test_vacuum_with_open_sessions(self):
        keep = []
        for r in range(8):
            s = self.tx.begin()
            s.move(0, 2, 5)
            s.set(0, "A-r%d" % r)
            s.set(3, "item-r%d" % r)
            s.publish()
            if r in (1, 5):
                keep.append(self.tx.begin())
        expected_old = [list(s) for s in keep]
        expected_current = self.current()

        segments_before = {f for f in os.listdir(self.txn_dir) if f.startswith("seg-")}
        self.assertTrue(segments_before)
        self.tx.vacuum()
        segments_after = {f for f in os.listdir(self.txn_dir) if f.startswith("seg-")}
        # superseded segments are reclaimed, one compacted segment remains
        self.assertEqual(len(segments_after), 1)
        self.assertTrue(segments_after.isdisjoint(segments_before))

        # the old views still read their original content, item by item
        for s, expected in zip(keep, expected_old):
            self.assertEqual([s[i] for i in range(len(s))], expected)
        self.assertEqual(self.current(), expected_current)
        for s in keep:
            s.cancel()

        # editing and vacuuming can continue afterwards
        s = self.tx.begin()
        s.set(0, "after vacuum")
        s.publish()
        self.tx.vacuum()
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(self.tx[0], "after vacuum")
        self.assertEqual(len(self.tx), 6)

    def test_vacuum_reclaims_intermediate_values(self):
        # every item is corrected several times; nothing is pinned
        for r in range(6):
            s = self.tx.begin()
            for i in range(6):
                s.set(i, "v%d-%d" % (r, i))
            s.publish()
        self.tx.vacuum()
        remaining = [f for f in os.listdir(self.txn_dir) if f.startswith("seg-")]
        self.assertEqual(len(remaining), 1)   # all intermediate values reclaimed
        self.assertEqual(self.current(), ["v5-%d" % i for i in range(6)])
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(self.current(), ["v5-%d" % i for i in range(6)])

    def test_vacuum_without_edits_is_noop(self):
        self.tx.vacuum()
        self.assertFalse(os.path.exists(self.txn_dir))
        self.assertEqual(self.current(), ["A", "B", "C", "D", "E", "F"])

    def test_vacuum_after_move_only_publishes(self):
        s = self.tx.begin()
        s.move(0, 2, 6)
        s.publish()
        self.tx.vacuum()
        self.assertEqual(self.current(), ["C", "D", "E", "F", "A", "B"])
        self.tx.close()
        self.tx = pysos.TransactionalList(self.path)
        self.assertEqual(self.current(), ["C", "D", "E", "F", "A", "B"])


class TestEdgeCases(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP, exist_ok=True)
        self.path = os.path.join(TEMP, self._testMethodName + ".sos")
        self.txn_dir = self.path + ".txn"
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)

    def tearDown(self):
        if os.path.isdir(self.txn_dir):
            shutil.rmtree(self.txn_dir)

    def test_empty_playlist(self):
        make_list(self.path, [])
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(len(tx), 0)
        s = tx.begin()
        self.assertEqual(len(s), 0)
        self.assertEqual(list(s), [])
        self.assertEqual(s[:], [])
        s.publish()          # nothing staged: no-op
        tx.vacuum()
        tx.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(len(tx), 0)
        tx.close()

    def test_single_item_playlist(self):
        make_list(self.path, ["only"])
        tx = pysos.TransactionalList(self.path)
        s = tx.begin()
        with self.assertRaises(ValueError):
            s.move(0, 1, 0)  # no gap can be separated from the interval
        with self.assertRaises(ValueError):
            s.move(0, 1, 1)
        s.set(0, "corrected")
        s.publish()
        self.assertEqual(list(tx), ["corrected"])
        tx.close()

    def test_non_contiguous_item_ids(self):
        # delete items with the plain list API first: keys become sparse
        db = pysos.List(self.path)
        db.clear()
        for v in ["A", "B", "C", "D", "E"]:
            db.append(v)
        del db[1]            # removes key 1
        del db[2]            # removes key 3
        db.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), ["A", "C", "E"])
        s = tx.begin()
        s.set(1, "C2")       # targets the item, whatever its id is
        s.publish()
        self.assertEqual(list(tx), ["A", "C2", "E"])
        tx.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), ["A", "C2", "E"])
        tx.close()

    def test_two_item_swap_via_move(self):
        make_list(self.path, ["A", "B"])
        tx = pysos.TransactionalList(self.path)
        s = tx.begin()
        s.move(0, 1, 2)
        s.publish()
        self.assertEqual(list(tx), ["B", "A"])
        tx.close()

    def test_concurrent_vacuums_serialize(self):
        import threading
        make_list(self.path, ["v%d" % i for i in range(10)])
        tx = pysos.TransactionalList(self.path)
        for r in range(5):
            s = tx.begin()
            s.set(r, "r%d" % r)
            s.publish()
        errors = []

        def run_vacuum():
            try:
                tx.vacuum()
            except Exception as exc:      # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=run_vacuum) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(errors, [])
        self.assertEqual(list(tx), ["r0", "r1", "r2", "r3", "r4",
                                    "v5", "v6", "v7", "v8", "v9"])
        tx.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(len(tx), 10)
        tx.close()

    def test_use_after_close(self):
        make_list(self.path, ["A", "B"])
        tx = pysos.TransactionalList(self.path)
        tx.close()
        tx.close()           # closing twice is fine
        with self.assertRaises(ValueError):
            tx.begin()
        with self.assertRaises(ValueError):
            tx[0]
        with self.assertRaises(ValueError):
            tx.vacuum()

    def test_context_manager(self):
        make_list(self.path, ["A", "B"])
        with pysos.TransactionalList(self.path) as tx:
            s = tx.begin()
            s.set(0, "A2")
            s.publish()
        with pysos.TransactionalList(self.path) as tx:
            self.assertEqual(list(tx), ["A2", "B"])


if __name__ == "__main__":
    unittest.main()
