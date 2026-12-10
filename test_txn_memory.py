"""Memory footprint scenario for the transactional playlist editor.

A large playlist (256 items x ~512 KiB of ASCII data) is prepared by another
process with the plain pySOS list API. This process then opens it with the
transactional interface, publishes 32 rounds of reorder + data corrections
(keeping the sessions opened after rounds 1 and 16), vacuums while those two
old sessions are still open, and finally reads the two old views and the
current view item by item.

The peak RSS increment of this process, compared to the moment right after
the library was imported (playlist not yet opened), must stay below 48 MiB.

Run directly:  python3 test_txn_memory.py
"""

import gc
import os
import shutil
import subprocess
import sys
import time

N = 256                 # playlist items
SIZE = 512 * 1024       # bytes of ASCII data per item
ROUNDS = 32
KEEP_AT = (1, 16)       # rounds after which an old session is kept
RSS_BUDGET = 48 * 1024  # KiB

HERE = os.path.dirname(os.path.abspath(__file__))
DIR = os.path.join(HERE, "temp", "txn-memory")
PATH = os.path.join(DIR, "playlist.sos")

# a varied, deterministic block of printable ASCII used as value filler
_unit = "".join(chr(33 + (i * 7) % 94) for i in range(9973))
BLOCK = (_unit * (SIZE // len(_unit) + 2))[:SIZE + 512]


def initial_value(i):
    prefix = "item-%04d-" % i
    return prefix + BLOCK[i:i + SIZE - len(prefix)]


def round_value(r, pos):
    prefix = "round-%02d-pos-%03d-" % (r, pos)
    return prefix + BLOCK[pos + r:pos + r + SIZE - len(prefix)]


def initial_tag(i):
    return "item-%04d-" % i


def round_tag(r, pos):
    return "round-%02d-pos-%03d-" % (r, pos)


SETUP = r"""
import sys
sys.path.insert(0, %r)
import pysos

N, SIZE = %d, %d
unit = "".join(chr(33 + (i * 7) %% 94) for i in range(9973))
block = (unit * (SIZE // len(unit) + 2))[:SIZE + 512]

db = pysos.List(sys.argv[1])
db.clear()
for i in range(N):
    prefix = "item-%%04d-" %% i
    db.append(prefix + block[i:i + SIZE - len(prefix)])
db.close()
print("setup done")
""" % (HERE, N, SIZE)


def peak_rss_kib():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmHWM"):
                return int(line.split()[1])
    raise RuntimeError("VmHWM not found")


def apply_move(tags, s, e, g):
    seg = tags[s:e]
    rest = tags[:s] + tags[e:]
    idx = g - (e - s) if g > e else g
    return rest[:idx] + seg + rest[idx:]


def main():
    start = time.time()
    if os.path.isdir(DIR):
        shutil.rmtree(DIR)
    os.makedirs(DIR)

    # another process prepares the playlist with the plain pySOS list API
    subprocess.run([sys.executable, "-I", "-c", SETUP, PATH], check=True)
    print("%.2fs: playlist prepared by another process" % (time.time() - start))

    # baseline: library imported, playlist not yet opened
    import pysos
    gc.collect()
    baseline = peak_rss_kib()

    tx = pysos.TransactionalList(PATH)
    print("%.2fs: playlist opened (%d items)"
          % ((time.time() - start), len(tx)))

    # an independent in-memory model of the expected tags, for verification
    model = [initial_tag(i) for i in range(N)]
    snapshots = {}

    kept = []
    for r in range(1, ROUNDS + 1):
        s, e, g = (r * 5) % 150, (r * 5) % 150 + 4, (r * 5) % 150 + 50
        positions = [(r * 11 + j * 37) % N for j in range(4)]

        session = tx.begin()
        session.move(s, e, g)
        for pos in positions:
            session.set(pos, round_value(r, pos))
        session.publish()

        # corrections address positions of the pre-move read view, so the
        # model tags the items first and the reorder then permutes them
        for pos in positions:
            model[pos] = round_tag(r, pos)
        model = apply_move(model, s, e, g)
        if r in KEEP_AT:
            snapshots[r] = list(model)
            kept.append(tx.begin())   # keep an old session open
        if r % 8 == 0:
            print("%.2fs: %d/%d rounds published" % (time.time() - start, r, ROUNDS))

    tx.vacuum()   # with the two old sessions still open
    print("%.2fs: vacuum done with %d old sessions open"
          % (time.time() - start, len(kept)))

    # read the two old views and the current view, one item at a time
    views = kept + [None]   # None = current view, read through tx directly
    expected_views = [snapshots[r] for r in KEEP_AT] + [model]
    consumed = 0
    for view, expected in zip(views, expected_views):
        assert len(view if view else tx) == N
        for i in range(N):
            value = view[i] if view else tx[i]
            assert len(value) == SIZE, (len(value), SIZE)
            assert value.startswith(expected[i]), (i, value[:32], expected[i])
            consumed += len(value) + len(value.encode("utf8"))
    print("%.2fs: %d views x %d items read and verified (%.0f MiB consumed)"
          % (time.time() - start, len(views), N, consumed / 2**20))

    for session in kept:
        session.cancel()
    tx.close()

    peak = peak_rss_kib()
    delta = peak - baseline
    print("%.2fs: peak RSS delta = %.1f MiB (budget 48 MiB)"
          % (time.time() - start, delta / 1024))
    shutil.rmtree(DIR)   # release the several hundred MiB of test data
    assert delta <= RSS_BUDGET, "peak RSS increment %.1f MiB exceeds 48 MiB" \
                                % (delta / 1024)
    print("OK")


if __name__ == "__main__":
    main()
