"""Tests for paired TransactionalList cross-hall handovers (TransactionalPair).

Covers the contract from the task specification:

* two already-used TransactionalList files are opened as one pair and a
  single PairView snapshots both halls at the same point in time;
* a handover selected through an opened source side view + position resolves
  the stable item, carries the newest published data (even after moves and
  corrections in the source), removes the source entry and appends a fresh
  independent entry at the receiver tail while preserving all other order;
* identical values stay independent; an item handed out cannot be handed
  again through its old position and a later hand-back creates a new entry;
* withdrawn tickets are rejected and an old edit session correcting a
  handed-out item fails its whole publish with ConflictError;
* pair views taken concurrently with a handover see the ticket in exactly
  one hall; handovers keep working while either hall's vacuum is copying and
  ordinary corrections/subscriptions keep their semantics;
* confirmed handovers survive a sudden process exit and a partially written
  handover tail / data page is rolled back to the source on pair reopen;
* named subscriptions on both halls keep catching ordinary publishes and
  the new handover events across reopen.
"""

import json
import os
import random
import shutil
import subprocess
import sys
import threading
import time
import unittest

import pysos
from pysos import _encode_record

WORKSPACE = os.path.dirname(os.path.abspath(__file__))
TEMP = os.path.join(WORKSPACE, "temp", "pair")


def make_list(path, values):
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class PairTestCase(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP, exist_ok=True)
        self.root = os.path.join(TEMP, self._testMethodName)
        shutil.rmtree(self.root, ignore_errors=True)
        os.makedirs(self.root, exist_ok=True)
        self.east_path = os.path.join(self.root, "east.sos")
        self.west_path = os.path.join(self.root, "west.sos")
        self._pairs = []
        self._txs = []

    def tearDown(self):
        for pair in reversed(self._pairs):
            try:
                pair.close()
            except Exception:
                pass
        for tx in reversed(self._txs):
            try:
                tx.close()
            except Exception:
                pass
        shutil.rmtree(self.root, ignore_errors=True)

    def seed(self, east=("E0", "E1"), west=("W0", "W1", "W2", "W3")):
        make_list(self.east_path, list(east))
        make_list(self.west_path, list(west))

    def pair(self, *args, **kwargs):
        p = pysos.TransactionalPair(*args, **kwargs)
        self._pairs.append(p)
        return p

    def tx(self, path):
        t = pysos.TransactionalList(path)
        self._txs.append(t)
        return t


class TestPairBasics(PairTestCase):
    def test_construction_and_aliases(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        self.assertIsInstance(p, pysos.TransactionalPair)
        self.assertIs(pysos.Pair, pysos.TransactionalPair)
        self.assertEqual(p.east.path, os.path.abspath(self.east_path))
        self.assertEqual(p.west.path, os.path.abspath(self.west_path))
        self.assertEqual(p.east_role, "east")
        self.assertEqual(p.west_role, "west")
        # factory + functional aliases exist
        p2 = pysos.open_pair(self.east_path, self.west_path)
        self._pairs.append(p2)
        self.assertIsInstance(p2, pysos.TransactionalPair)
        self.assertTrue(hasattr(pysos, "open_pair"))
        self.assertTrue(callable(pysos.handover))

    def test_requires_two_distinct_lists(self):
        self.seed()
        with self.assertRaises(TypeError):
            pysos.TransactionalPair()
        with self.assertRaises(ValueError):
            self.pair(self.east_path, self.east_path)

    def test_pair_view_covers_both_halls_at_once(self):
        self.seed(east=["东A", "东B"], west=["W0", "W1", "W2"])
        p = self.pair(self.east_path, self.west_path)
        view = p.view()
        self.assertIsInstance(view, pysos.PairView)
        self.assertEqual(len(view.east), 2)
        self.assertEqual(len(view.west), 3)
        self.assertEqual(list(view.east), ["东A", "东B"])
        self.assertEqual(list(view.west), ["W0", "W1", "W2"])
        self.assertEqual(view.west[1], "W1")
        self.assertEqual(view.west[-1], "W2")
        self.assertEqual(view.west[1:], ["W1", "W2"])
        self.assertEqual(view.east.item_ids, (0, 1))
        self.assertEqual(view.west.item_ids, (0, 1, 2))
        self.assertEqual(view["west"], view.west)
        self.assertEqual(view[1], view.west)
        rows = view.inventory()
        self.assertEqual([e.value for e in rows["east"]], ["东A", "东B"])
        self.assertEqual([(e.hall, e.position, e.item) for e in rows["west"]],
                         [("west", 0, 0), ("west", 1, 1), ("west", 2, 2)])
        view.close()

    def test_basic_handover_removes_source_appends_receiver(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        view = p.view()
        result = p.handover(view.west, 2)   # W2 (stable id 2)

        self.assertEqual(result.tid, 1)
        self.assertEqual(result.source_role, "west")
        self.assertEqual(result.dest_role, "east")
        self.assertEqual(result.source_item, 2)
        self.assertEqual(result.destination_item, -1)
        self.assertEqual(result.dest_item, -1)
        self.assertEqual(result.value, "W2")
        self.assertEqual(result.source_position, 2)
        self.assertEqual(result.destination_position, 2)
        self.assertEqual(result["value"], "W2")
        self.assertEqual(result.to_dict()["tid"], 1)

        # source: exactly the selected entry gone, other relative order kept
        self.assertEqual(tuple(p.west._current.order), (0, 1, 3))
        self.assertEqual(list(p.west), ["W0", "W1", "W3"])
        # receiver: one fresh entry at the tail
        self.assertEqual(tuple(p.east._current.order), (0, 1, -1))
        self.assertEqual(list(p.east), ["E0", "E1", "W2"])
        self.assertEqual(len(p.east), 3)
        # pair history
        self.assertEqual([h["tid"] for h in p.handover_history()], [1])
        view.close()

    def test_side_view_convenience_and_module_function(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        view = p.view()
        result = pysos.handover(view.west, 1)   # module-level helper
        self.assertEqual(result.source_item, 1)
        self.assertEqual(list(p.west), ["W0", "W2", "W3"])
        self.assertEqual(list(p.east)[-1], "W1")
        # method on the side view itself
        east_view = p.view()
        result2 = east_view.east.handover(0)
        self.assertEqual(result2.source_role, "east")
        self.assertEqual(result2.source_item, 0)
        self.assertEqual(list(p.east), ["E1", "W1"])
        self.assertEqual(list(p.west)[-1], "E0")
        east_view.close()

    def test_role_string_and_pair_view_call_shapes(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        # role string + current position
        r1 = p.handover("west", 0)
        self.assertEqual(r1.source_item, 0)       # W0
        self.assertEqual(list(p.west), ["W1", "W2", "W3"])
        # pair view + role + position positional style
        pv = p.view()
        r2 = p.handover(pv, "west", 0)
        self.assertEqual(r2.source_item, 1)       # pv.west snapshot head is W1
        self.assertEqual(list(p.west), ["W2", "W3"])
        # the stale side view now names an already-handed item -> conflict
        with self.assertRaises(pysos.HandoverConflictError):
            p.handover(source=pv.west, position=0)
        pv.close()
        # keyword form on a current side view
        cur = p.view()
        r3 = p.handover(source=cur.west, position=1)   # W3 at current pos 1
        self.assertEqual(r3.source_item, 3)
        self.assertEqual(list(p.west), ["W2"])
        cur.close()

    def test_equal_data_entries_are_independent(self):
        self.seed(east=["E"], west=["DUP", "DUP", "OTHER"])
        p = self.pair(self.east_path, self.west_path)
        v = p.view()
        r1 = p.handover(v.west, 0)   # first DUP (id 0)
        self.assertEqual(r1.destination_item, -1)
        v2 = p.view()
        r2 = p.handover(v2.west, 0)  # the other DUP (id 1) is now at pos 0
        self.assertEqual(r2.source_item, 1)
        self.assertEqual(r2.destination_item, -2)
        east_values = list(p.east)
        self.assertEqual(east_values, ["E", "DUP", "DUP"])
        self.assertEqual(p.east.item_ids if hasattr(p.east, "item_ids")
                         else tuple(p.east._current.order), (0, -1, -2))
        self.assertEqual(list(p.west), ["OTHER"])

    def test_handover_carries_latest_data_after_move_and_correction(self):
        self.seed(west=["W0", "W1", "W2", "W3"])
        p = self.pair(self.east_path, self.west_path)

        # An old pair view taken before the source edits keeps the old order.
        old_view = p.view()
        self.assertEqual(old_view.west.item_ids, (0, 1, 2, 3))

        # West edits the ticket at view position 2 and reorders:
        # move [3,4) to gap 1 -> [W0, W3, W1, W2]; correct id 2's data.
        session = p.west.begin()
        session.move(3, 4, 1)
        session.set(2, {"code": "WO-2", "note": "由东馆接手", "rev": 7})
        session.publish()

        # A fresh view sees the moved/corrected order; locate id 2 in it.
        fresh = p.view()
        pos = fresh.west.item_ids.index(2)
        self.assertEqual(pos, 3)
        self.assertEqual(fresh.west[pos]["rev"], 7)

        # Hand over through the OLD view's original position 2: it still names
        # stable item id 2, and the commit carries the newest published data.
        result = p.handover(old_view.west, 2)
        self.assertEqual(result.source_item, 2)
        self.assertEqual(result.value,
                         {"code": "WO-2", "note": "由东馆接手", "rev": 7})
        self.assertEqual(list(p.east)[-1],
                         {"code": "WO-2", "note": "由东馆接手", "rev": 7})
        # source order after removal follows the NEW current order minus id 2
        self.assertEqual(tuple(p.west._current.order), (0, 3, 1))
        self.assertEqual(list(p.west), ["W0", "W3", "W1"])
        old_view.close()
        fresh.close()

    def test_already_handed_item_cannot_be_handed_again_via_old_position(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        old = p.view()
        p.handover(old.west, 2)

        with self.assertRaises(pysos.HandoverConflictError) as ctx:
            p.handover(old.west, 2)
        self.assertIsInstance(ctx.exception, pysos.ConflictError)
        self.assertIn("no longer in the west hall", str(ctx.exception))

        # the same stale selection through the view convenience method
        with self.assertRaises(pysos.HandoverConflictError):
            old.west.handover(2)

        # nothing changed by the rejected calls
        self.assertEqual(list(p.west), ["W0", "W1", "W3"])
        self.assertEqual(list(p.east), ["E0", "E1", "W2"])
        self.assertEqual(len(p.handover_history()), 1)
        old.close()

        # a CURRENT view selects the surviving entries normally
        cur = p.view()
        r = p.handover(cur.west, 2)   # W3 (id 3) now at position 2
        self.assertEqual(r.source_item, 3)
        self.assertEqual(list(p.west), ["W0", "W1"])
        cur.close()

    def test_handback_creates_fresh_entry_and_does_not_revive_old_id(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        original_west_view = p.view()
        r1 = p.handover(original_west_view.west, 2)   # west id2 -> east -1
        self.assertEqual(r1.destination_item, -1)

        # East corrects the transferred ticket while it owns the new id.
        es = p.east.begin()
        east_pos = tuple(p.east._current.order).index(-1)
        es.set(east_pos, "东馆检修完成")
        es.publish()

        # Hand it back through a current east view (tail entry).
        ev = p.view()
        back = p.handover(ev.east, len(ev.east) - 1)
        self.assertEqual(back.source_role, "east")
        self.assertEqual(back.source_item, -1)
        self.assertEqual(back.dest_role, "west")
        self.assertEqual(back.destination_item, -1)   # fresh west id
        self.assertEqual(back.value, "东馆检修完成")

        # The original west id 2 is never back; the hand-back is a new tail.
        self.assertNotIn(2, tuple(p.west._current.order))
        self.assertEqual(tuple(p.west._current.order), (0, 1, 3, -1))
        self.assertEqual(list(p.west), ["W0", "W1", "W3", "东馆检修完成"])
        self.assertEqual(tuple(p.east._current.order), (0, 1))
        self.assertEqual(list(p.east), ["E0", "E1"])

        # The pre-transfer west view still selects the dead original id and is
        # rejected; it must not reactivate id 2.
        with self.assertRaises(pysos.HandoverConflictError):
            p.handover(original_west_view.west, 2)
        self.assertNotIn(2, tuple(p.west._current.order))
        original_west_view.close()
        ev.close()

    def test_withdrawn_ticket_cannot_be_handed_over(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        view = p.view()
        p.west.withdraw(view.west, 1)   # withdraw W1 (id 1)

        with self.assertRaises(pysos.HandoverConflictError):
            p.handover(view.west, 1)
        # the withdrawal remains visible and no transfer happened
        self.assertIs(p.west[1], pysos.WITHDRAWN)
        self.assertEqual(len(p.west), 4)
        self.assertEqual(len(p.east), 2)
        self.assertEqual(len(p.handover_history()), 0)
        view.close()

        # a non-withdrawn neighbour can still be handed over
        v2 = p.view()
        r = p.handover(v2.west, 0)
        self.assertEqual(r.source_item, 0)
        v2.close()

    def test_old_edit_session_correction_of_handed_item_conflicts_whole_publish(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)

        # An editing session opened before the handover stages a correction
        # for the ticket it still sees at view position 2 (stable id 2).
        editor = p.west.begin()
        editor.set(2, "stale correction for handed ticket")
        # plus a correction for a surviving item and a reorder
        editor.set(0, "surviving correction")
        editor.move(0, 1, 3)

        view = p.view()
        p.handover(view.west, 2)     # id 2 leaves west
        view.close()

        with self.assertRaises(pysos.ConflictError) as cm:
            editor.publish()
        self.assertEqual(cm.exception.handed_over_positions, (2,))
        self.assertIn("handed over", str(cm.exception))
        # the whole publish was rejected: nothing applied
        self.assertFalse(editor.ended)
        self.assertEqual(list(p.west), ["W0", "W1", "W3"])
        self.assertEqual(p.west[0], "W0")
        self.assertEqual(tuple(p.west._current.order), (0, 1, 3))

        # the session can re-stage and retry without the ghost correction
        editor.unset(2)
        editor.unmove()
        editor.clear_staging()
        editor.set(0, "surviving correction")
        editor.publish()
        self.assertTrue(editor.ended)
        self.assertEqual(p.west[0], "surviving correction")

    def test_accepts_preopened_instances(self):
        self.seed()
        east_tx = self.tx(self.east_path)
        west_tx = self.tx(self.west_path)
        p = self.pair(east_tx, west_tx)   # adopted instances
        view = p.view()
        r = p.handover(view.west, 0)
        self.assertEqual(r.source_item, 0)
        # Pair.close must not close stores it did not open
        p.close()
        self._pairs.remove(p)
        self.assertFalse(east_tx._closed)
        self.assertFalse(west_tx._closed)
        self.assertEqual(list(west_tx), ["W1", "W2", "W3"])
        east_tx.close()
        west_tx.close()
        self._txs.remove(east_tx)
        self._txs.remove(west_tx)

    def test_custom_role_names_and_chinese_aliases(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path,
                      roles=("东馆", "西馆"))
        self.assertEqual(tuple(p._stores), ("东馆", "西馆"))
        r = p.handover("西馆", 2)
        self.assertEqual(r.source_role, "西馆")
        self.assertEqual(r.dest_role, "东馆")
        view = p.view()
        self.assertIs(view["西馆"], view.west)
        view.close()


class TestPairConcurrency(PairTestCase):
    def test_concurrent_views_never_see_target_in_both_halls(self):
        k = 8
        self.seed(east=["E%d" % i for i in range(2)],
                  west=["TARGET-%d" % i for i in range(k)])
        p = self.pair(self.east_path, self.west_path)
        stop = threading.Event()
        violations = []
        reads = [0]
        read_lock = threading.Lock()

        def reader():
            while not stop.is_set():
                try:
                    view = p.view()
                    try:
                        for i in range(k):
                            marker = "TARGET-%d" % i
                            in_w = sum(1 for e in view.west.entries()
                                       if e.value == marker)
                            in_e = sum(1 for e in view.east.entries()
                                       if e.value == marker)
                            if in_w + in_e != 1 or in_w > 1 or in_e > 1:
                                violations.append((i, in_w, in_e))
                    finally:
                        view.close()
                    with read_lock:
                        reads[0] += 1
                except Exception as exc:  # pragma: no cover
                    violations.append("reader-error:%r" % exc)

        readers = [threading.Thread(target=reader) for _ in range(4)]
        for t in readers:
            t.start()
        time.sleep(0.1)

        # Transfer the markers one by one, always the current west head.
        for i in range(k):
            view = p.view()
            try:
                r = p.handover(view.west, 0)
                self.assertEqual(r.value, "TARGET-%d" % i)
            finally:
                view.close()
            time.sleep(0.005)

        time.sleep(0.2)
        stop.set()
        for t in readers:
            t.join(10)
        self.assertEqual(violations, [])
        self.assertGreater(reads[0], 50)

        east_values = list(p.east)
        for i in range(k):
            self.assertIn("TARGET-%d" % i, east_values)
        self.assertEqual(list(p.west), [])
        self.assertEqual(len(p.east), 2 + k)

    def test_many_concurrent_handovers_keep_lineage_conservation(self):
        n_west, n_east = 30, 10
        self.seed(east=["E-%d" % i for i in range(n_east)],
                  west=["W-%d" % i for i in range(n_west)])
        p = self.pair(self.east_path, self.west_path)
        rnd = random.Random(20261210)
        errors = []
        successes = []
        conflict_count = [0]

        def worker():
            try:
                for _ in range(12):
                    view = p.view()
                    try:
                        n_west = len(view.west)
                        if n_west == 0:
                            break   # every west ticket has moved east
                        pos = rnd.randrange(n_west)
                        try:
                            r = p.handover(view.west, pos)
                            successes.append(r.tid)
                        except pysos.HandoverConflictError:
                            conflict_count[0] += 1
                    finally:
                        view.close()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(60)
        self.assertEqual(errors, [])
        self.assertGreater(len(successes), 10)
        # entry count is conserved across the pair by every handover
        self.assertEqual(len(p.east) + len(p.west), n_east + n_west)

        # Replay the durable ledger to derive the exact expected id sets.
        west_ids = set(range(n_west))
        east_ids = set(range(n_east))
        for rec in p.handover_history():
            if rec["source_role"] == "west":
                self.assertIn(rec["source_item"], west_ids)
                west_ids.discard(rec["source_item"])
                east_ids.add(rec["dest_item"])
            else:
                self.assertIn(rec["source_item"], east_ids)
                east_ids.discard(rec["source_item"])
                west_ids.add(rec["dest_item"])
        self.assertEqual(set(p.west._current.order), west_ids)
        self.assertEqual(set(p.east._current.order), east_ids)

    def test_handover_and_corrections_progress_during_vacuum(self):
        self.seed(east=["E%02d" % i for i in range(12)],
                 west=["W%02d" % i for i in range(16)])
        p = self.pair(self.east_path, self.west_path)
        # build non-base segments/history in both halls
        for i in range(4):
            s = p.west.begin()
            s.set(i % 8, "west-r%d" % i)
            s.publish()
            s = p.east.begin()
            s.set(i % 6, "east-r%d" % i)
            s.publish()

        old_view = p.view()   # pin snapshots across the vacuum
        copying = threading.Event()
        release = threading.Event()
        errors = []
        handover_done = threading.Event()
        correction_done = threading.Event()
        handover_result = []

        def west_progress(done, total):
            if done == 1:
                copying.set()
                release.wait(15)

        def vacuum_west():
            try:
                p.west.vacuum(progress=west_progress)
            except Exception as exc:  # pragma: no cover
                errors.append(("vacuum-west", exc))

        def handover_worker():
            try:
                view = p.view()
                # Hand over the LAST west item: removing the tail leaves the
                # positions of the other tickets (and of the concurrent
                # position-addressed correction at pos 10) stable.
                r = p.handover(view.west, len(view.west) - 1)
                handover_result.append(r)
                view.close()
                handover_done.set()
            except Exception as exc:  # pragma: no cover
                errors.append(("handover", exc))
                handover_done.set()

        def correction_worker(store, tag, pos):
            try:
                s = store.begin()
                s.set(pos, tag + "-concurrent")
                s.publish()
                correction_done.set()
            except Exception as exc:  # pragma: no cover
                errors.append((tag, exc))

        vt = threading.Thread(target=vacuum_west)
        ht = threading.Thread(target=handover_worker)
        ct1 = threading.Thread(target=correction_worker,
                               args=(p.west, "west-corr", 10))
        ct2 = threading.Thread(target=correction_worker,
                               args=(p.east, "east-corr", 7))
        vt.start()
        self.assertTrue(copying.wait(15), "vacuum copy phase did not start")
        ht.start()
        ct1.start()
        ct2.start()
        self.assertTrue(handover_done.wait(15), "handover blocked by vacuum")
        self.assertTrue(correction_done.wait(15), "correction blocked")
        release.set()
        vt.join(30)
        for t in (ht, ct1, ct2):
            t.join(15)
        self.assertEqual(errors, [])
        self.assertFalse(vt.is_alive())

        result = handover_result[0]
        # the handover's data is queryable after the vacuum finished
        self.assertIn(result.value, list(p.east))
        self.assertEqual(p.west[10], "west-corr-concurrent")
        self.assertEqual(p.east[7], "east-corr-concurrent")
        # the pre-vacuum view still reads its pinned snapshot
        self.assertEqual(len(old_view.west), 16)
        self.assertEqual(len(old_view.east), 12)
        old_view.close()

        # organizing the east hall afterwards also keeps everything readable
        p.east.vacuum()
        p.west.vacuum()
        self.assertIn(result.value, list(p.east))
        self.assertEqual(p.west[10], "west-corr-concurrent")
        self.assertEqual(p.east[7], "east-corr-concurrent")

        # and everything survives a pair reopen
        p.close()
        self._pairs.remove(p)
        p2 = self.pair(self.east_path, self.west_path)
        self.assertIn(result.value, list(p2.east))
        self.assertEqual(p2.west[10], "west-corr-concurrent")
        self.assertEqual(p2.east[7], "east-corr-concurrent")
        self.assertEqual(len(p2.handover_history()), 1)

    def test_handover_into_vacuuming_hall_and_correction_there(self):
        self.seed(east=["E%02d" % i for i in range(16)],
                 west=["W%02d" % i for i in range(12)])
        p = self.pair(self.east_path, self.west_path)
        # history so the east vacuum has non-base ranges to copy
        for i in range(4):
            s = p.east.begin()
            s.set(i % 6, "east-history-%d" % i)
            s.publish()
            s = p.west.begin()
            s.set(i % 5, "west-history-%d" % i)
            s.publish()

        copying = threading.Event()
        release = threading.Event()
        errors = []
        ho_done = threading.Event()
        corr_done = threading.Event()
        ho_result = []

        def east_progress(done, total):
            if done == 1:
                copying.set()
                release.wait(15)

        def vacuum_east():
            try:
                p.east.vacuum(progress=east_progress)
            except Exception as exc:  # pragma: no cover
                errors.append(("vacuum-east", exc))

        def handover_into_east():
            try:
                view = p.view()
                # hand over the west tail; the receiver (east) is vacuuming
                r = p.handover(view.west, len(view.west) - 1)
                ho_result.append(r)
                view.close()
                ho_done.set()
            except Exception as exc:  # pragma: no cover
                errors.append(("handover", exc))
                ho_done.set()

        def correct_east():
            try:
                s = p.east.begin()
                s.set(3, "east-during-vacuum")   # pos 3 unaffected by tail append
                s.publish()
                corr_done.set()
            except Exception as exc:  # pragma: no cover
                errors.append(("east-corr", exc))
                corr_done.set()

        vt = threading.Thread(target=vacuum_east)
        ht = threading.Thread(target=handover_into_east)
        ct = threading.Thread(target=correct_east)
        vt.start()
        self.assertTrue(copying.wait(15))
        ht.start()
        ct.start()
        self.assertTrue(ho_done.wait(15))
        self.assertTrue(corr_done.wait(15))
        release.set()
        vt.join(30)
        ht.join(15)
        ct.join(15)
        self.assertEqual(errors, [])
        self.assertFalse(vt.is_alive())

        r = ho_result[0]
        self.assertEqual(r.dest_role, "east")
        # the transferred data survived the receiver's vacuum swap
        self.assertEqual(p.east[-1], r.value)
        self.assertIn("east-during-vacuum", list(p.east))
        self.assertEqual(p.east[3], "east-during-vacuum")
        p.close()
        self._pairs.remove(p)
        p2 = self.pair(self.east_path, self.west_path)
        self.assertEqual(p2.east[-1], r.value)
        self.assertEqual(p2.east[3], "east-during-vacuum")
        # west kept its setup corrections and lost only the handed tail W11
        self.assertEqual(len(p2.west), 11)
        self.assertEqual([p2.west[i] for i in range(4)],
                         ["west-history-%d" % i for i in range(4)])
        self.assertEqual(p2.west[4:], ["W%02d" % i for i in range(4, 11)])
        self.assertNotIn("W11", list(p2.west))


class TestPairCrashRecovery(PairTestCase):
    def test_pair_view_snapshot_reads_survive_source_vacuum(self):
        self.seed(east=["E0"], west=["A", "B", "C", "D"])
        p = self.pair(self.east_path, self.west_path)
        # A correction creates a non-base segment pinned by the view below.
        s = p.west.begin()
        s.set(0, "A-corrected")
        s.publish()

        old_view = p.view()   # west version references seg-1 for item 0
        self.assertEqual(old_view.west[0], "A-corrected")

        # Hand over a different item (position 2 -> stable id 2 "C").
        r = p.handover(old_view.west, 2)
        self.assertEqual(r.source_item, 2)

        # Vacuum the source while the old pair view is still open: its pinned
        # ranges must be migrated and its snapshot reads stay intact.
        p.west.vacuum()
        self.assertEqual(old_view.west[0], "A-corrected")
        self.assertEqual(old_view.west[1], "B")
        self.assertEqual(old_view.west[2], "C")   # snapshot ownership/value
        self.assertEqual(len(old_view.west), 4)
        # current state reflects the handover and the correction
        self.assertEqual(list(p.west), ["A-corrected", "B", "D"])
        self.assertEqual(list(p.east), ["E0", "C"])
        old_view.close()

        p.close()
        self._pairs.remove(p)
        p2 = self.pair(self.east_path, self.west_path)
        self.assertEqual(list(p2.west), ["A-corrected", "B", "D"])
        self.assertEqual(list(p2.east), ["E0", "C"])

    def test_orphan_handover_records_are_rolled_back_on_reopen(self):
        self.seed(east=["E0", "E1"], west=["W0", "W1", "W2", "W3", "W4", "W5"])
        p = self.pair(self.east_path, self.west_path)
        r1 = p.handover(p.view().west, 0)   # confirmed tid 1: W0 -> east -1
        self.assertEqual(r1.tid, 1)
        pair_dir = p._pair_dir
        p.close()
        self._pairs.remove(p)

        west_txn = self.west_path + ".txn"
        east_txn = self.east_path + ".txn"
        ledger = os.path.join(pair_dir, "handovers")

        # Orphan source record: a complete xout for a NEW transfer (tid 999)
        # whose pair commit marker was never written (crash after source write).
        orphan_xout = {"t": "xout", "seq": 2, "tid": 999, "item": 1,
                       "role": "west", "order": [2, 3, 4, 5]}
        with open(os.path.join(west_txn, "journal"), "ab") as f:
            f.write(_encode_record(orphan_xout))

        # Torn pair ledger tail (partial commit line).
        with open(ledger, "ab") as f:
            f.write(b'{"t":"handover","seq":2,"tid":2,"value":')

        # A partial data page left at the end of the west store.
        with open(os.path.join(west_txn, "seg-99.data"), "wb") as f:
            f.write(b'"partial-segment-page')

        # Orphan destination record + its data page in the east store.
        page = json.dumps("ORPHAN-VALUE", ensure_ascii=False).encode() + b"\n"
        with open(os.path.join(east_txn, "seg-2.data"), "wb") as f:
            f.write(page)
        orphan_xin = {"t": "xin", "seq": 2, "tid": 998, "item": -2,
                      "role": "east",
                      "origin": {"role": "west", "item": 99},
                      "order": [0, 1, -1, -2],
                      "values": {"-2": ["seg-2.data", 0, len(page)]}}
        with open(os.path.join(east_txn, "journal"), "ab") as f:
            f.write(_encode_record(orphan_xin))

        # Reopen the pair: recovery rolls the in-flight transfer back.
        p2 = self.pair(self.east_path, self.west_path)
        self.assertEqual(list(p2.west),
                         ["W1", "W2", "W3", "W4", "W5"])  # W0 stays gone
        self.assertEqual(list(p2.east), ["E0", "E1", "W0"])
        self.assertEqual([h["tid"] for h in p2.handover_history()], [1])
        self.assertFalse(os.path.exists(os.path.join(east_txn, "seg-2.data")))
        self.assertFalse(os.path.exists(os.path.join(west_txn, "seg-99.data")))
        # seq high-water marks prevent reusing the stripped records' seqs
        with open(os.path.join(west_txn, "seq.hwm"), encoding="utf-8") as f:
            self.assertEqual(f.read().strip(), "2")
        with open(os.path.join(east_txn, "seq.hwm"), encoding="utf-8") as f:
            self.assertEqual(f.read().strip(), "2")

        # Recovery leaves the duty officer able to keep handing over.
        r2 = p2.handover(p2.view().west, 0)   # current head is W1 (id 1)
        self.assertEqual(r2.tid, 2)
        self.assertEqual(r2.source_item, 1)
        self.assertEqual(r2.destination_item, -2)
        self.assertEqual(list(p2.west), ["W2", "W3", "W4", "W5"])
        self.assertEqual(list(p2.east), ["E0", "E1", "W0", "W1"])

        p2.close()
        self._pairs.remove(p2)
        p3 = self.pair(self.east_path, self.west_path)
        self.assertEqual([h["tid"] for h in p3.handover_history()], [1, 2])
        self.assertEqual(list(p3.west), ["W2", "W3", "W4", "W5"])
        self.assertEqual(list(p3.east), ["E0", "E1", "W0", "W1"])

    def test_orphan_after_one_hall_vacuumed_is_also_rolled_back(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        p.handover(p.view().west, 0)
        # West finishes organizing its storage (journal -> compact snapshot).
        p.west.vacuum()
        p.close()
        self._pairs.remove(p)

        west_journal = self.west_path + ".txn/journal"
        with open(west_journal, "rb") as f:
            lines = f.readlines()
        self.assertTrue(any(b'"t":"snap"' in line for line in lines))

        # Crash while writing the NEXT handover's source record after the
        # compacted journal: a complete orphan xout at the tail.
        orphan = {"t": "xout", "seq": 2, "tid": 77, "item": 2,
                  "role": "west", "order": [1, 3]}
        with open(west_journal, "ab") as f:
            f.write(_encode_record(orphan))

        p2 = self.pair(self.east_path, self.west_path)
        # snapshot state (W0 already handed out) plus the orphan removed
        self.assertEqual(list(p2.west), ["W1", "W2", "W3"])
        self.assertEqual(list(p2.east)[-1], "W0")
        r = p2.handover(p2.view().west, 0)
        self.assertEqual(r.source_item, 1)
        p2.close()

    def test_sudden_process_exit_after_confirmed_handovers(self):
        self.seed(east=["E0", "E1"], west=["W%d" % i for i in range(8)])
        child = (
            "import sys\n"
            "sys.path.insert(0, %r)\n"
            "import pysos\n"
            "pair = pysos.TransactionalPair(sys.argv[1], sys.argv[2])\n"
            "for i in range(4):\n"
            "    view = pair.view()\n"
            "    r = pair.handover(view.west, 0)\n"
            "    assert r.value == 'W%%d' %% i, r.value\n"
            "    view.close()\n"
            "os_exit = __import__('os')._exit\n"
            "os_exit(0)\n"
        ) % WORKSPACE
        proc = subprocess.run(
            [sys.executable, "-I", "-c", child,
             self.east_path, self.west_path],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)

        p = self.pair(self.east_path, self.west_path)
        self.assertEqual([h["tid"] for h in p.handover_history()], [1, 2, 3, 4])
        self.assertEqual(list(p.west), ["W4", "W5", "W6", "W7"])
        self.assertEqual(list(p.east), ["E0", "E1",
                                        "W0", "W1", "W2", "W3"])
        # continue after the crash
        r = p.handover(p.view().west, 0)
        self.assertEqual(r.source_item, 4)
        self.assertEqual(list(p.west), ["W5", "W6", "W7"])
        p.close()
        self._pairs.remove(p)
        p2 = self.pair(self.east_path, self.west_path)
        self.assertEqual(len(p2.handover_history()), 5)
        self.assertEqual(list(p2.east)[-1], "W4")

    _CRASH_CHILD = r'''
import sys, os
sys.path.insert(0, "__WORKSPACE__")
import pysos
east_p, west_p, stage = sys.argv[1], sys.argv[2], sys.argv[3]
pair = pysos.TransactionalPair(east_p, west_p)
with pair._lock:
    src, dst = pair.west, pair.east
    locks = pair._ordered_locks([src, dst])
    with locks[0], locks[1]:
        cur = src._current
        item = cur.order[0]
        latest = src._read_version_item(cur, item)
        tid = pair._last_tid + 1
        src_seq = src._last_seq + 1
        dst_seq = dst._last_seq + 1
        new_item = dst._alloc_xfer_item_id()
        src_order = tuple(x for x in cur.order if x != item)
        dst_order = tuple(dst._current.order) + (new_item,)
        refs = dst._write_segment("seg-%d.data" % dst_seq,
                                  [(new_item, latest)])
        src._commit_xfer_out(seq=src_seq, tid=tid, item=item,
                             new_order=src_order, role="west")
        if stage == "after-source":
            os._exit(7)
        dst._commit_xfer_in(seq=dst_seq, tid=tid, item=new_item,
                            value=latest,
                            origin={"role": "west", "path": west_p,
                                    "item": item},
                            new_order=dst_order, ref=refs[new_item],
                            role="east")
        if stage == "after-locals":
            os._exit(8)
        pair._append_ledger({"t": "handover", "seq": tid, "tid": tid})
        os._exit(0)
'''

    def _run_mid_handover_crash(self, stage, exit_code):
        self.seed(east=["E0", "E1"], west=["W0", "W1", "W2", "W3"])
        child_code = self._CRASH_CHILD.replace("__WORKSPACE__", WORKSPACE)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", child_code,
             self.east_path, self.west_path, stage],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, exit_code, proc.stderr)

        p = self.pair(self.east_path, self.west_path)
        # No committed handover: the in-flight ticket stays with the source.
        self.assertEqual(p.handover_history(), ())
        self.assertEqual(list(p.west), ["W0", "W1", "W2", "W3"])
        self.assertEqual(list(p.east), ["E0", "E1"])
        # orphan data pages were reclaimed and the pair can keep working
        east_segs = [n for n in os.listdir(self.east_path + ".txn")
                     if n.startswith("seg-") and n.endswith(".data")]
        self.assertEqual(east_segs, [])
        r = p.handover(p.view().west, 0)
        self.assertEqual(r.tid, 1)
        self.assertEqual(r.value, "W0")
        self.assertEqual(list(p.west), ["W1", "W2", "W3"])
        self.assertEqual(list(p.east)[-1], "W0")
        return p

    def test_real_crash_after_source_commit_rolls_back(self):
        self._run_mid_handover_crash("after-source", 7)

    def test_real_crash_after_both_local_commits_rolls_back(self):
        self._run_mid_handover_crash("after-locals", 8)


class TestPairSubscriptions(PairTestCase):
    def test_subscriptions_catch_publishes_and_handovers_and_resume(self):
        self.seed()
        p = self.pair(self.east_path, self.west_path)
        wsub = p.west.subscribe("west-audit")
        esub = p.east.subscribe("east-audit")

        # an ordinary correction on west before the handover
        s = p.west.begin()
        s.set(0, "W0-corrected")
        s.publish()

        view = p.view()
        r = p.handover(view.west, 2)   # W2 -> east
        view.close()

        wbatch = wsub.read(limit=20)
        wtypes = [(rec["type"], rec.get("tid")) for rec in wbatch.records]
        self.assertIn(("put", None), wtypes)
        self.assertIn(("handover-out", r.tid), wtypes)
        hout = next(rec for rec in wbatch.records
                    if rec["type"] == "handover-out")
        self.assertEqual(hout["item"], 2)
        self.assertEqual(hout["order"], [0, 1, 3])
        wsub.confirm(wbatch.token)

        ebatch = esub.read(limit=20)
        self.assertEqual(len(ebatch.records), 1)
        hin = ebatch.records[0]
        self.assertEqual(hin["type"], "handover-in")
        self.assertEqual(hin["tid"], r.tid)
        self.assertEqual(hin["item"], -1)
        self.assertEqual(hin["origin_item"], 2)
        self.assertEqual(hin["value"], "W2")
        self.assertEqual(hin["order"], [0, 1, -1])
        esub.confirm(ebatch.token)

        # an ordinary publish after the handover carries the new membership
        s = p.west.begin()
        s.set(1, "W1-corrected")
        s.publish()
        batch = wsub.read(limit=20)
        self.assertEqual([rec["type"] for rec in batch.records], ["put"])
        self.assertEqual(batch.records[0]["order"], [0, 1, 3])
        wsub.confirm(batch.token)

        p.close()
        self._pairs.remove(p)

        # reopen: cursors resume; the confirmed batches are not replayed
        p2 = self.pair(self.east_path, self.west_path)
        wsub2 = p2.west.subscribe("west-audit")
        esub2 = p2.east.subscribe("east-audit")
        self.assertEqual(wsub2.cursor, 3)   # west seqs: put1, xout2, put3
        self.assertEqual(esub2.cursor, 1)    # east xin seq 1
        self.assertEqual(list(wsub2.read()), [])
        self.assertEqual(list(esub2.read()), [])

        # a fresh handover is audited through the resumed subscription
        r2 = p2.handover(p2.view().west, 0)  # W0-corrected (id0)
        batch = wsub2.read(limit=20)
        self.assertEqual([rec["type"] for rec in batch.records],
                         ["handover-out"])
        self.assertEqual(batch.records[0]["tid"], r2.tid)
        batch2 = esub2.read(limit=20)
        self.assertEqual([rec["type"] for rec in batch2.records],
                         ["handover-in"])
        wsub2.confirm(batch.token)
        esub2.confirm(batch2.token)


class TestPairStoryEndToEnd(PairTestCase):
    """The exact equipment-group scenario from the task statement."""

    def test_west_revises_as_taken_by_east_then_pair_handovers(self):
        self.seed(east=["东馆检修单-1"],
                  west=[{"id": 1, "task": "空调", "owner": "西馆"},
                        {"id": 2, "task": "电梯", "owner": "西馆"},
                        {"id": 3, "task": "水管", "owner": "西馆"}])
        p = self.pair(self.east_path, self.west_path)

        # West revises one ticket's material and publishes it ("由东馆接手").
        session = p.west.begin()
        session.set(1, {"id": 2, "task": "电梯", "owner": "东馆接手",
                        "note": "西馆已核实，转东馆跟进"})
        session.publish()

        # Before the pair handover the west list still contains the ticket and
        # the east list does not: the old behaviour the task describes.
        self.assertEqual(len(p.west), 3)
        self.assertEqual(len(p.east), 1)
        self.assertNotIn("电梯", [v.get("task") if isinstance(v, dict) else v
                                 for v in p.east])

        # Duty officer opens ONE view covering both halls and checks ownership.
        view = p.view()
        west_rows = view.inventory()["west"]
        target_pos = next(e.position for e in west_rows
                           if e.value["id"] == 2)
        self.assertEqual(view.west[target_pos]["owner"], "东馆接手")

        # Hand over through that opened source view + position.
        result = p.handover(view.west, target_pos)
        self.assertEqual(result.value["owner"], "东馆接手")

        # Both halls now agree on the result and the officer can re-check in
        # one fresh two-hall view.
        check = p.view()
        self.assertEqual(len(check.west), 2)
        self.assertEqual([e.value["id"] for e in check.west.entries()
                          if isinstance(e.value, dict)], [1, 3])
        east_tickets = [e.value for e in check.east.entries()]
        self.assertEqual(len(east_tickets), 2)
        handed = east_tickets[-1]
        self.assertEqual(handed["id"], 2)
        self.assertEqual(handed["owner"], "东馆接手")
        check.close()

        # The ORIGINAL source view + position still names the original entry
        # (the second seeded row is stable item id 1, whose payload id is 2),
        # which is gone from the west current membership: it can never hand
        # the same original entry again (and no new entry is revived).
        with self.assertRaises(pysos.HandoverConflictError):
            p.handover(view.west, target_pos)
        self.assertNotIn(1, tuple(p.west._current.order))
        self.assertEqual([e.value["id"] for e in p.view().west.entries()],
                         [1, 3])
        view.close()

        p.close()
        self._pairs.remove(p)
        # Reopen after a clean close: both ownership and material persist.
        p2 = self.pair(self.east_path, self.west_path)
        check = p2.view()
        self.assertEqual(len(check.west), 2)
        self.assertEqual(len(check.east), 2)
        self.assertEqual(check.east[-1]["note"], "西馆已核实，转东馆跟进")
        check.close()


if __name__ == "__main__":
    unittest.main()
