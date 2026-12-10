pySOS: Simple Objects Storage
=============================

> persistant dictionaries and lists for python

This is ideal for lists or dictionaries which either need persistence,
are too big to fit in memory or both.

There are existing alternatives like `shelve`, which are very good too.
There main difference with `pysos` is that:

- only the index is kept in memory, not the values (so you can hold more data than what would fit in memory)
- it provides both persistent dicts *and* lists
- objects must be json "dumpable" (no cyclic references, etc.)
- it's fast (much faster than `shelve` on windows, but slightly slower than native `dbms` on linux)
- it's unbuffered by design: when the function returns, you are sure it has been written on disk
- it's safe: even if the machine crashes in the middle of a big write, data will not be corrupted
- it is platform independent, unlike `shelve` which relies on an underlying `dbm` implementation, which may vary from system to system
- the data is stored in a plain text format

Usage
-----

`pip install pysos`

Dictionaries:
```
import pysos
db = pysos.Dict('somefile')
db['hello'] = 'persistence!'
```

Lists:
```
import pysos
db = pysos.List('somefile')
db.append('it is now saved in the file')
```


Transactional list editing
--------------------------

`pysos.TransactionalList` opens an *existing* pySOS list file and adds
multi-version, transactional editing on top of it. The original file is
never modified: the editing state lives in a companion `<path>.txn`
directory (a crash safe journal plus value segments). One instance can be
shared by any number of threads.

```
import pysos
tx = pysos.TransactionalList('somefile')

session = tx.begin()          # ordered read view as of now
len(session)
session[2]                    # positional read
session[1:4]                  # slices work too

session.move(1, 3, 5)         # stage a reorder: move items [1,3) to gap 5
session.set(2, 'new value')   # stage a data correction (view position)
session.publish()             # confirms atomically, then the session ends

tx.vacuum()                   # reclaim the space of superseded versions
tx.close()
```

- Each publish confirms *one reorder and/or any number of data corrections*
  atomically: if anything conflicts, nothing is applied.
- A correction targets the item itself, even if it has since moved. It
  conflicts only if another publish corrected the same item since the
  session opened (correcting it back to its original value still counts).
- A reorder stays valid while the moved segment, its former neighbours and
  the target gap's neighbours are still in place. Data changes never
  invalidate a reorder, and a reorder never overwrites confirmed data.
- On a conflict, `publish()` raises `pysos.ConflictError` and the session
  stays open (re-stage and retry, or `cancel()`).
- Sessions opened earlier keep reading their ordinary snapshot values
  undisturbed, even across a `vacuum()`; new sessions see each published
  result at once. A permanent withdrawal is the deliberate global exception:
  its tombstone is visible in every view after confirmation.
- Confirmed publishes survive a sudden process exit; a partially written
  publish never takes effect. Unfinished sessions are not kept across
  restarts.
- Values are read from disk on every access (never cached), so even very
  large lists can be edited and vacuumed with a small memory footprint.

Permanent withdrawal (tombstones)
---------------------------------

An item can be permanently withdrawn without removing its position from the
ordered playlist. The operation is addressed through an open read view and
a position in that view, so it targets the stable item identity even if the
item has since moved:

```
view = tx.begin()          # any open read view
tx.withdraw(view, 2)       # withdraw the item at view position 2

# Equivalent convenience call on the view itself:
view.withdraw(2)

tx[2] is pysos.WITHDRAWN  # True; the marker is distinct from JSON None
```

- Withdrawal is a confirmed, fsynced journal operation. Calling it again for
  the same stable item is idempotent and returns the same marker.
- The item remains in `len()` and in every view's original ordering. Reads
  started after confirmation return `pysos.WITHDRAWN` for that item in both
  newly opened views and views opened before the withdrawal.
- Two values with identical content are separate stable items; withdrawing
  one does not affect the other.
- A withdrawn item can still be moved. A publish that stages a data
  correction for a withdrawn item fails atomically with
  `pysos.ConflictError`; the whole publish is rejected and the session stays
  open.
- Withdrawals survive process restarts through the journal and compact
  snapshots. A truncated final journal record is ignored.
- `tx.vacuum()` omits withdrawn values from the compacted segment and
  reclaims segment pages used only by withdrawn/obsolete versions.
  Descriptors still needed by open views for other items remain readable;
  descriptors used only by withdrawn history are closed so their disk blocks
  are released even while the old view object remains open.


Named audit subscriptions
--------------------------

The two auditor endpoints (one checking the program scheduling, the other the
data corrections) may go offline for a whole show. A *named subscription* gives
each of them an independent, durable reader position over the stream of
confirmed commits, so neither ever misses an intermediate publish.

```
import pysos
tx = pysos.TransactionalList('somefile')

auditor = tx.subscribe('data-audit')   # first use anchors after the
                                       # currently published state
# ... edits happen, possibly while this process is away ...
batch = auditor.read(limit=100)        # next whole records; reading moves nothing
for record in batch.records:
    handle(record)                     # audit the batch
auditor.confirm(batch.token)           # durably confirm the batch boundary
```

Reopening the same name (in this process or a new one) resumes exactly where
its last confirmation stopped, even after a `vacuum()` or a process restart:

```
tx.close()
tx = pysos.TransactionalList('somefile')
auditor = tx.subscribe('data-audit')   # resumes at the confirmed position
```

- One successful publish produces exactly one stream record; empty publishes,
  conflicting publishes and repeated (idempotent) withdrawals produce none.
- A publish record carries the items actually corrected with the data
  confirmed by that publish, and, when the publish reordered the playlist, the
  moved segment plus the **full order after the publish**. The reorder and the
  corrections of one publish always appear in the same record.
- Reads are batched by record count (`limit`); a record is never split across a
  batch boundary. Records arrive in the list's actual commit order.
- The stable item identity is used everywhere, so equal data or a moved
  position never confuses two items.
- Reading never advances progress. After processing a batch the auditor
  confirms its opaque credential. Retrying the same confirmation moves nothing,
  an older confirmation cannot roll the cursor backwards, and a credential
  minted for another subscription name is rejected (`pysos.InvalidBatchError`).
- A first permanent withdrawal is itself one record, naming the withdrawn item.
  Once that withdrawal has been confirmed by a subscription, any later catch-up
  of the item's *older* corrections returns only the stable id and
  `"withdrawn": true` instead of the historical value; the record's place in
  the stream, its reorder information and the other entries of the same publish
  are all preserved.
- Confirmations are fsynced before returning, so a sudden process exit after a
  returned-success confirmation keeps it valid; a partially written cursor is
  treated as the earliest position, so no record is ever skipped. A publish
  that only reached disk partially stays invisible in both the list and the
  stream.

Record shapes:

```
# a successful publish
{"type": "put", "seq": 7,
 "corrections": [{"item": 3, "value": "A2"}],
 "order": [4, 0, 3, 1, 2, 5],     # full playlist order after the publish
 "moved": [3]}                     # only present when reordered

# a first permanent withdrawal
{"type": "withdraw", "seq": 8, "item": 3, "order": [4, 0, 3, 1, 2, 5]}
```

The dispatcher can keep publishing and confirming while a `vacuum()` runs.
Vacuum compacts the event stream down to the **slowest** auditor: history that
every subscription has confirmed is dropped and the disk space of the old data
used only by that history is released, even if a subscriber is still offline
and owes newer, unconfirmed commits. The current playlist, open edit views and
every subscription's unconfirmed backlog stay readable throughout.

The convenience methods are also available as `open_subscription`,
`read_subscription`/`catch_up`/`pull`/`fetch`, `confirm_subscription`/`ack`,
`subscription_cursor` and `subscriptions`; a `Subscription` handle exposes the
same `read`/`confirm` operations and works as a context manager.


Paired halls and cross-list handovers (`TransactionalPair`)
----------------------------------------------------------

Two `TransactionalList`s that manage two buildings (for example an east and a
west hall) can be opened *as a pair* in one process. The pair adds a
same-instant read view covering both lists and a crash-safe handover of one
ticket from one hall to the other:

```
import pysos

pair = pysos.TransactionalPair("east.sos", "west.sos")
# also available as pysos.Pair(...) or pysos.open_pair(...)

view = pair.view()          # one point in time for BOTH halls
len(view.east)              # east read-only snapshot (a PairSideView)
len(view.west)               # west read-only snapshot
view.west[2]                # positional / slice reads work as in a session
view.west.item_ids          # stable item ids in the snapshot order
view.inventory()            # {"east": [PairEntry...], "west": [PairEntry...]}

# The duty officer picks the ticket through the opened source view and a
# position in it -- exactly like tx.withdraw(view, position).
result = pair.handover(view.west, 2)   # west position 2 -> east
print(result)
# HandoverResult(tid=1, west#2 -> east#-1)
result.source_item          # stable id the ticket had in the source (2)
result.destination_item     # fresh stable id assigned in the receiver (-1)
result.value                # the newest published source data carried across
result.destination_position # the appended tail position in the receiver
pair.close()
```

`pair.east`/`pair.west` are the ordinary `TransactionalList` instances, so all
existing editing, withdrawal, subscription and `vacuum()` semantics keep
working per hall. The pair also accepts already-open instances
(`pysos.Pair(east_tx, west_tx)`), custom role labels
(`TransactionalPair(a, b, roles=("东馆", "西馆"))`; role strings `"east"`/
`"west"`/`"东馆"`/`"西馆"` and `view["西馆"]` all resolve), and
`east_tx.pair_with(west_tx)`. Method/constructor aliases include
`Pair`, `CrossHall`, `HandoverPair`, `open_pair`, `pair.transfer(...)`,
`side_view.handover(pos)` and the functional `pysos.handover(view.west, 2)`.

Handover semantics and guarantees:

- The ticket is resolved from the **opened source view's** order and position,
  so moving the ticket inside the source after the view was opened does not
  select a different item. At commit time the pair re-checks that the item is
  still in the source's current playlist and not permanently withdrawn, then
  carries the item's **latest published data** (including corrections and
  reorders that happened after the view).
- On confirmation the original stable id is removed from the source's current
  order and one **fresh stable id** is appended at the receiver's tail. The
  relative order of every other entry in both halls is unchanged; two entries
  with identical content remain independent items.
- An already handed-out id can never be handed again through an old view
  position: the commit raises `pysos.HandoverConflictError` (which is also a
  `pysos.ConflictError`). A later hand-back creates another fresh tail entry
  in the original hall; the original entry never becomes active again.
- An edit session opened in the source hall before the handover that stages a
  correction for the handed-out item fails its whole `publish()` with
  `pysos.ConflictError` (the exception's `handed_over_positions` lists the
  conflicting view positions); nothing is applied and the session stays open
  to re-stage and retry.
- A `pair.view()` captures both hall version pointers under both store commit
  locks while serialized with handovers, so a view taken concurrently with a
  handover sees the ticket in exactly one hall, before or after the transfer.
  Earlier views keep reading their then-current ownership and data; the pair
  side views participate in vacuum pinning/migration just like edit sessions,
  and the permanent-withdrawal rule still applies globally per hall.
- Handovers stay possible while either hall runs `vacuum()`: the vacuum copy
  phase does not hold the store commit lock, and the pair never holds its lock
  across a vacuum. Concurrent ordinary publishes, corrections and subscription
  confirms on both halls work as before; `pair.vacuum("east")` vacuums one
  hall and `pair.vacuum()` both.
- Each side records its own crc-framed `xout`/`xin` journal record (with the
  shared transfer id) and a matching subscription stream event
  (`"type": "handover-out"` / `"handover-in"`, the latter inlining the carried
  value), so each hall's named auditors keep their durable catch-up/confirm
  semantics. The pair additionally keeps a small crash-safe ledger
  (`<common-dir>/.pysos-pair-<hash>/handovers` by default, or `state_dir=`).
  The ledger's `handover` record is the single whole-transfer commit marker,
  written only after both hall journal commits are fsynced.

Crash recovery:

- Reopening the pair scans the ledger and both hall journals/streams *before*
  the stores replay. A transfer whose pair commit marker is missing (a crash at
  any point of the two-sided write, including a torn final record or a
  partially written data page) is treated as in-flight: its orphan `xout`/
  `xin` records and data pages are stripped/reclaimed, a seq high-water mark
  prevents sequence reuse, and the ticket remains handled by the source hall.
- Every ledger-confirmed handover, together with all ordinary publishes and
  corrections, is preserved across a sudden process exit; the duty officer can
  reopen the pair, check both halls, hand tickets over and vacuum again. The
  two halls may have been vacuumed at different times; compact snapshots and
  the pair recovery compose correctly.


Performance
-----------

Just to give a ballpark figure, there is a mini benchmark included in `test_benchmark.py`.
Here are the results on my laptop:

    Writes: 28521 / second
    Reads: 188502 / second

The test is just writing 100k small key/values, and reading them all too.
It's just meant to give a rough idea.

It writes every time you set a value, but only the key/value pair.
So the cost of adding an item stays constant.
On the other hand, lots of updates / deletes / re-inserts would lead to data fragmentation in the file.
This might deteriorate performance in the long run.


F.A.Q.
------

### Is it thread safe?

No. It's not thread safe.
In practice, synchronization mechanisms are typically desired on a higher level anyway.

### Why not make it async writes?

In the original version, there was a switch to choose between sync and async mode.
However, it turned out to have only a relatively small impact on overall performance.
Less than 25% on the hardware/OS/data I tested if I remember right.
Since the benefits seem rather low, I removed the flag and the associated code altogether, 
in order to ensure safety by default.
IMHO, it's preferable to loose a few microseconds rather than data upon a crash.


### Why not use memory mapped files?

I experimented with that too. In my experience, with the hardware/OS/data I tested,
it turned out to ...*suck*. Using memory mapped files lead to inconsistent and unpredictible performance,
often much slower than direct file access.

