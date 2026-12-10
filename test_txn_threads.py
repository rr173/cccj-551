import os
import shutil
import threading
import unittest

import pysos


TEMP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "temp", "txn-threads")


def make_list(path, values):
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class TestConcurrentEditing(unittest.TestCase):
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

    def test_one_instance_many_threads_disjoint_corrections(self):
        n = 32
        make_list(self.path, ["item-%d" % i for i in range(n)])
        tx = pysos.TransactionalList(self.path)
        errors = []
        rounds = 25

        def worker(chunk):
            try:
                for r in range(rounds):
                    s = tx.begin()
                    for i in range(chunk, n, 4):
                        s.set(i, "t%d-r%d-i%d" % (chunk, r, i))
                    s.publish()   # disjoint items: never conflicts
            except Exception as exc:   # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(c,)) for c in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])

        # every confirmed correction is there, from every thread
        for chunk in range(4):
            for i in range(chunk, n, 4):
                self.assertEqual(tx[i], "t%d-r%d-i%d" % (chunk, rounds - 1, i))
        tx.close()

        # and the state survives a reopen
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(tx[0], "t0-r24-i0")
        self.assertEqual(len(tx), n)
        tx.close()

    def test_concurrent_moves_serialize_or_conflict(self):
        make_list(self.path, ["A", "B", "C", "D", "E", "F", "G", "H"])
        tx = pysos.TransactionalList(self.path)
        successes = []
        failures = []

        def mover(start, gap, count):
            ok = ko = 0
            for _ in range(count):
                s = tx.begin()
                s.move(start, start + 2, gap)
                try:
                    s.publish()
                    ok += 1
                except pysos.ConflictError:
                    s.cancel()
                    ko += 1
            successes.append(ok)
            failures.append(ko)

        # both threads move the same interval to the same gap: they race
        threads = [threading.Thread(target=mover, args=(1, 6, 20)),
                   threading.Thread(target=mover, args=(1, 6, 20))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # at least one publish per round trip succeeded; no crash, no hang
        self.assertTrue(sum(successes) >= 2)
        self.assertEqual(sum(successes) + sum(failures), 40)
        # the playlist is still a consistent permutation of the same items
        self.assertEqual(sorted(list(tx)), ["A", "B", "C", "D", "E", "F", "G", "H"])
        tx.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(sorted(list(tx)), ["A", "B", "C", "D", "E", "F", "G", "H"])
        tx.close()

    def test_vacuum_completes_with_open_sessions_and_concurrent_publish(self):
        make_list(self.path, ["v0-%d" % i for i in range(16)])
        tx = pysos.TransactionalList(self.path)
        # a few rounds of history, keeping two sessions opened at different times
        keep = []
        for r in range(6):
            s = tx.begin()
            for i in range(4):
                s.set(i, "r%d-i%d" % (r, i))
            s.publish()
            if r in (1, 4):
                keep.append(tx.begin())
        expected_old = [list(s) for s in keep]

        copying = threading.Event()
        published = threading.Event()
        release = threading.Event()
        errors = []

        def progress(done, total):
            if done == 1:
                copying.set()                 # the vacuum copy is in progress
                release.wait(10)              # let the publisher work meanwhile

        def publisher():
            try:
                copying.wait(10)              # publish while vacuum is running
                s = tx.begin()
                s.set(8, "concurrent")
                s.move(0, 2, 16)
                s.publish()
                published.set()
            except Exception as exc:          # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=publisher)
        t.start()
        vacuum_done = []

        def run_vacuum():
            try:
                tx.vacuum(progress=progress)
                vacuum_done.append(True)
            except Exception as exc:          # pragma: no cover
                errors.append(exc)

        v = threading.Thread(target=run_vacuum)
        v.start()
        self.assertTrue(published.wait(10))   # the publish completed mid-vacuum
        release.set()
        v.join(30)
        t.join(10)
        self.assertEqual(errors, [])
        self.assertEqual(vacuum_done, [True])

        # the concurrent publish is part of the current playlist
        current = list(tx)
        self.assertIn("concurrent", current)
        # the two old views still read their original content
        for s, expected in zip(keep, expected_old):
            self.assertEqual(list(s), expected)
        for s in keep:
            s.cancel()
        tx.close()

        # everything, including the mid-vacuum publish, survives a reopen
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), current)
        tx.close()

    def test_reads_do_not_block_publishes(self):
        make_list(self.path, ["x" * 2000 + str(i) for i in range(8)])
        tx = pysos.TransactionalList(self.path)
        stop = threading.Event()
        errors = []

        def reader():
            try:
                s = tx.begin()
                while not stop.is_set():
                    for i in range(len(s)):
                        s[i]
                s.cancel()
            except Exception as exc:          # pragma: no cover
                errors.append(exc)

        readers = [threading.Thread(target=reader) for _ in range(3)]
        for t in readers:
            t.start()
        for r in range(30):
            s = tx.begin()
            s.set(r % 8, "value-%d" % r)
            s.publish()
        stop.set()
        for t in readers:
            t.join(30)
        self.assertEqual(errors, [])
        self.assertEqual(tx[7 % 8], "value-23")
        tx.close()


if __name__ == "__main__":
    unittest.main()
