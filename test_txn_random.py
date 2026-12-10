"""Randomized differential test for the transactional playlist editor.

An independent in-memory model re-implements the specification (snapshot
views, reorder validity, correction conflicts, atomic publish) and random
operation sequences are replayed against both the model and the library.
"""

import os
import random
import shutil
import unittest

import pysos


TEMP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "temp", "txn-random")


class Model:
    """Independent re-implementation of the specified semantics."""

    def __init__(self, values):
        self.initial = list(values)
        # versions: list of (order, values, corrected) ; order holds item ids
        self.versions = [(list(range(len(values))),
                          {i: v for (i, v) in enumerate(values)},
                          set())]

    def current(self):
        return self.versions[-1]

    def current_playlist(self):
        (order, values, _) = self.current()
        return [values[item] for item in order]

    def playlist_of(self, version_index):
        (order, values, _) = self.versions[version_index]
        return [values[item] for item in order]

    def publish(self, base_index, move, corrections):
        """Returns True if the publish must succeed, and applies it."""
        (base_order, _, _) = self.versions[base_index]
        n = len(base_order)
        (cur_order, cur_values, _) = self.current()

        # correction conflicts: items corrected since the session opened
        items = {base_order[pos] for pos in corrections}
        corrected_since = set()
        for (_, _, corrected) in self.versions[base_index + 1:]:
            corrected_since |= corrected
        if items & corrected_since:
            return False

        # reorder validity, checked by brute force on the current order
        if move is not None:
            (s, e, g) = move
            seg = base_order[s:e]
            left = base_order[s - 1] if s > 0 else None
            right = base_order[e] if e < n else None
            block = ([left] if left is not None else []) + seg \
                  + ([right] if right is not None else [])
            ok = True
            if s == 0:
                ok = cur_order[:len(block)] == block
            if ok and e == n:
                ok = cur_order[len(cur_order) - len(block):] == block
            if ok and s > 0 and e < n:
                ok = any(cur_order[i:i + len(block)] == block
                         for i in range(len(cur_order) - len(block) + 1))
            if ok:
                if g == 0:
                    ok = cur_order[0] == base_order[0]
                elif g == n:
                    ok = cur_order[-1] == base_order[-1]
                else:
                    (gl, gr) = (base_order[g - 1], base_order[g])
                    ok = any(cur_order[i] == gl and cur_order[i + 1] == gr
                             for i in range(len(cur_order) - 1))
            if not ok:
                return False

        # apply: corrections target items, then the reorder permutes them
        new_values = dict(cur_values)
        for (pos, value) in corrections.items():
            new_values[base_order[pos]] = value
        if move is not None:
            (s, e, g) = move
            seg = base_order[s:e]
            rest = [item for item in cur_order if item not in set(seg)]
            if g == n:
                idx = len(rest)
            else:
                idx = rest.index(base_order[g])
            new_order = rest[:idx] + seg + rest[idx:]
        else:
            new_order = list(cur_order)
        self.versions.append((new_order, new_values, items))
        return True


class TestRandomized(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP, exist_ok=True)
        self.path = os.path.join(TEMP, "random.sos")
        self.txn_dir = self.path + ".txn"
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)

    def tearDown(self):
        if os.path.isdir(self.txn_dir):
            shutil.rmtree(self.txn_dir)

    def run_scenario(self, n, steps, seed):
        for p in (self.path, self.txn_dir):
            if os.path.isdir(p):
                shutil.rmtree(p)
            elif os.path.exists(p):
                os.unlink(p)
        rng = random.Random(seed)
        values = ["v0-%d" % i for i in range(n)]
        db = pysos.List(self.path)
        db.clear()
        for v in values:
            db.append(v)
        db.close()

        tx = pysos.TransactionalList(self.path)
        model = Model(values)
        # open sessions: (library session, model base version index, staged)
        sessions = []
        counter = [0]

        def random_move(view_len):
            s = rng.randrange(0, view_len)
            e = rng.randrange(s + 1, view_len + 1)
            gaps = [g for g in range(0, view_len + 1) if not (s <= g <= e)]
            if not gaps:
                return None
            return (s, e, rng.choice(gaps))

        try:
            for step in range(steps):
                action = rng.randrange(100)
                if action < 20 or not sessions:
                    # open a session
                    s = tx.begin()
                    sessions.append([s, len(model.versions) - 1, None, {}])
                elif action < 45:
                    # stage a move on a random session
                    (s, base, _, _) = rng.choice(sessions)
                    mv = random_move(n)
                    if mv is not None:
                        s.move(*mv)
                        for entry in sessions:
                            if entry[0] is s:
                                entry[2] = mv
                elif action < 70:
                    # stage a correction on a random session
                    (s, base, _, staged) = rng.choice(sessions)
                    pos = rng.randrange(n)
                    value = "w%d-%d" % (step, counter[0])
                    counter[0] += 1
                    s.set(pos, value)
                    staged[pos] = value
                elif action < 90:
                    # publish a random session and compare with the model
                    idx = rng.randrange(len(sessions))
                    (s, base, mv, staged) = sessions.pop(idx)
                    expected_ok = model.publish(base, mv, dict(staged))
                    if expected_ok:
                        s.publish()
                    else:
                        with self.assertRaises(pysos.ConflictError):
                            s.publish()
                        s.cancel()
                    self.assertEqual(list(tx), model.current_playlist(),
                                     "step %d (seed %d)" % (step, seed))
                else:
                    # cancel a random session
                    idx = rng.randrange(len(sessions))
                    sessions.pop(idx)[0].cancel()
                # occasionally vacuum
                if rng.randrange(100) < 8:
                    tx.vacuum()
                # open views must always match their model snapshot
                for (s, base, _, _) in sessions:
                    self.assertEqual(list(s), model.playlist_of(base),
                                     "view mismatch at step %d (seed %d)"
                                     % (step, seed))
            for (s, _, _, _) in sessions:
                s.cancel()
            tx.close()
            # the final state must survive a reopen
            tx = pysos.TransactionalList(self.path)
            self.assertEqual(list(tx), model.current_playlist())
            tx.close()
        finally:
            tx.close()

    def test_random_scenarios(self):
        for seed in range(6):
            with self.subTest(seed=seed):
                self.run_scenario(n=8, steps=120, seed=seed)

    def test_random_scenario_larger(self):
        self.run_scenario(n=30, steps=250, seed=99)


if __name__ == "__main__":
    unittest.main()
