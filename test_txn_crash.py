import os
import shutil
import subprocess
import sys
import unittest

import pysos
from pysos import _encode_record


TEMP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "temp", "txn-crash")
WORKSPACE = os.path.dirname(os.path.abspath(__file__))


def make_list(path, values):
    db = pysos.List(path)
    db.clear()
    for value in values:
        db.append(value)
    db.close()


class TestCrashRecovery(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP, exist_ok=True)
        self.path = os.path.join(TEMP, self._testMethodName + ".sos")
        self.txn_dir = self.path + ".txn"
        self.journal = os.path.join(self.txn_dir, "journal")
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)
        make_list(self.path, ["A", "B", "C", "D", "E", "F"])

    def tearDown(self):
        if os.path.isdir(self.txn_dir):
            shutil.rmtree(self.txn_dir)

    def publish_some(self):
        tx = pysos.TransactionalList(self.path)
        s = tx.begin()
        s.move(1, 3, 5)          # -> [A,D,E,B,C,F]
        s.set(2, "C1")
        s.publish()
        s = tx.begin()
        s.set(0, "A2")           # -> [A2,D,E,B,C1,F]
        s.publish()
        tx.close()
        return ["A2", "D", "E", "B", "C1", "F"]

    def test_confirmed_publishes_survive_reopen(self):
        expected = self.publish_some()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        tx.close()

    def test_partial_journal_record_is_dropped(self):
        expected = self.publish_some()
        # a third publish starts but only half of its record reaches the disk
        record = {"t": "put", "seq": 3, "order": [5, 4, 3, 2, 1, 0], "values": {}}
        line = _encode_record(record)
        with open(self.journal, "ab") as file:
            file.write(line[:len(line) // 2])
        size_before = os.path.getsize(self.journal)

        tx = pysos.TransactionalList(self.path)
        # the partial publish takes no effect, confirmed ones are preserved
        self.assertEqual(list(tx), expected)
        # the corrupt tail was truncated
        self.assertLess(os.path.getsize(self.journal), size_before)
        # and editing can continue
        s = tx.begin()
        s.set(5, "F2")
        s.publish()
        tx.close()

        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected[:-1] + ["F2"])
        tx.close()

    def test_complete_unconfirmed_record_may_appear(self):
        expected = self.publish_some()
        # a fully persisted record whose confirmation was lost: it may appear
        record = {"t": "put", "seq": 3, "order": [5, 4, 3, 2, 1, 0], "values": {}}
        with open(self.journal, "ab") as file:
            file.write(_encode_record(record))
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), ["F", "E", "D", "C1", "B", "A2"])
        tx.close()

    def test_partial_value_segment_is_dropped(self):
        expected = self.publish_some()
        # a third publish writes its values but crashes before the commit
        tx = pysos.TransactionalList(self.path)
        tx._write_segment("seg-3.data", [(0, "lost"), (1, "values")])
        tx.close()
        self.assertTrue(os.path.exists(os.path.join(self.txn_dir, "seg-3.data")))

        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        # the orphan segment was reclaimed
        self.assertFalse(os.path.exists(os.path.join(self.txn_dir, "seg-3.data")))
        tx.close()

    def test_interrupted_vacuum_is_harmless(self):
        expected = self.publish_some()
        # a vacuum starts writing its outputs but crashes before the swap
        os.makedirs(self.txn_dir, exist_ok=True)
        with open(os.path.join(self.txn_dir, "seg-vac-2-0.data"), "wb") as file:
            file.write(b'"partial')
        with open(self.journal + ".tmp", "wb") as file:
            file.write(b'# PYSOS-TXN v1\n{"t":"snap"')

        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        self.assertFalse(os.path.exists(self.journal + ".tmp"))
        self.assertFalse(os.path.exists(os.path.join(self.txn_dir, "seg-vac-2-0.data")))
        # vacuum can be run again
        tx.vacuum()
        self.assertEqual(list(tx), expected)
        tx.close()

        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        tx.close()

    def test_vacuum_snapshot_survives_reopen(self):
        expected = self.publish_some()
        tx = pysos.TransactionalList(self.path)
        tx.vacuum()
        tx.close()
        # the journal now holds a compact snapshot
        with open(self.journal, "rb") as file:
            lines = file.readlines()
        self.assertEqual(len(lines), 2)   # header + snapshot
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        tx.close()

    def run_child(self, code):
        # isolated mode (-I) so the child does not pick up local modules;
        # the workspace path is injected explicitly for "import pysos"
        child = "import sys\nsys.path.insert(0, %r)\n" % WORKSPACE + code
        subprocess.run([sys.executable, "-I", "-c", child, self.path],
                       check=True)

    def test_sudden_exit_between_publishes(self):
        # a real process crash (os._exit) after confirmed publishes
        child = """
import os, sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
for r in range(10):
    s = tx.begin()
    s.set(r % 4, "round-%d" % r)
    s.move(0, 2, 4)
    s.publish()
os._exit(0)   # sudden exit: no close(), no cleanup
"""
        self.run_child(child)
        tx = pysos.TransactionalList(self.path)
        # every confirmed publish is preserved, in the right order
        self.assertEqual(list(tx), ["round-8", "round-7", "round-6",
                                    "round-9", "E", "F"])
        # editing and vacuuming can continue after the crash
        s = tx.begin()
        s.set(0, "after-crash")
        s.publish()
        tx.vacuum()
        tx.close()
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(tx[0], "after-crash")
        self.assertEqual(len(tx), 6)
        tx.close()

    def test_sudden_exit_during_vacuum(self):
        expected = self.publish_some()
        child = """
import os, sys, pysos
tx = pysos.TransactionalList(sys.argv[1])
def stop(done, total):
    os._exit(0)   # crash in the middle of the vacuum copy
tx.vacuum(progress=stop)
"""
        self.run_child(child)
        tx = pysos.TransactionalList(self.path)
        self.assertEqual(list(tx), expected)
        tx.vacuum()   # can be completed again
        self.assertEqual(list(tx), expected)
        tx.close()


if __name__ == "__main__":
    unittest.main()
