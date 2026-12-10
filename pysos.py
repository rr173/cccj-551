"""SOS: Simple Objects Storage / persistant dictionaries and lists.

This is ideal for lists or dictionaries which either need persistence,
are too big to fit in memory or both. It's high performance.

Dictionaries
============

How is the file structured?
---------------------------

It's based on pure text files and might look like this:
```
# comment line
"key"    "value"
"content"    ["arbitrary JSON",123,true,null,["sub-list"],{"key":"value"}]
"encoding"    "UTF-8"
# commenting lines is useful to mark deleted items
# instead of rewriting a huge file
"foo"    123

# empty lines are allowed too
```
    

Each line is either an commented line starting with #.
Or a json key value pair separated by a tab.

How does it work?
-----------------

Two structures are kept in memory:
- a dictionary "key -> file offset"
- a list of free buckets (size, file offset), sorted by size

When an item is added, the best fitting bucket is looked up.
Or, if there is none, it's put at the end.

When an item is removed, simply set it's key size to 0 to mark it as deleted and add the bucket's (size,offset) to the "free list".

When an item is updated, we *NEVER* update the value in place.
Why not? Because if process is killed in the middle of the write, you'll have inconsistent data.
It'll contain a portion of the new value, and the remainder of the old value.
Therefore, we'll play it safe: write the new item, and when it's done, remove the old one.

In order to ensure proper consistency, it is therefore important to write the key size (marking it valid) at the very last.


What happens in case of a crash?
--------------------------------

By simply reading the file, we can build both the (key -> offset) index and the free buckets list on the fly.
And since we always add/update values safely by marking it valid at the end, we can ensure their consistency.

...as a last comment: when a bucket is filled with a smaller content, the remaining space becomes a new bucket.
...except if it's too small to be worthwhile (< 20 bytes). Here also, first write the new bucket, then resize the old one!



Lists
=====

What is it complicated anyway?
------------------------------
Imagine we would store it "in order" in a file:
````
A
B
C
...
```
This would be a disaster,since when we update B to B', we would have to either shift all following items, a no-go.
Or work with indexes:
````
1:A
#obsolete B
3:C
2:B'
...
```
That's already much better, and is the structure we use, thereby using a dictionary underneath.
With the only difference that the keys are ints.

The other difficulty are deletitions. If you remove B', you have to update all indexes following the item.
Going in the file and updating millions of indexes is a no-go too.


How does it work?
-----------------
Using a very simple but efficient trick!
First, new items will always use an autoincrement as key.
Then, a mapping will be used:
list index -> dict key -> value

The way to perform the mapping is utterly simple: it's the sorted keys of the dictionary!
"""

# In addition to the plain Dict/List storage above, this module provides a
# TransactionalList: multi-version, thread safe, crash safe transactional
# editing (reorder + data corrections) on top of an existing pySOS list
# file. See the "Transactional playlist editing" section further below.

import io
import os
import os.path
import bisect
import logging
import collections.abc
import shutil
import threading
import weakref
import zlib
try:
    import ujson as json
except:
    import json

logger = logging.getLogger(__name__)
#logger.addHandler(logging.NullHandler())
    
def parseLine(line):
    #print(line)
    (left, sep, right) = line.partition(b'\t')
    key = json.loads( left.decode('utf8') )
    value = json.loads( right.decode('utf8') )
    return ( key, value )
    
def parseKey(line):
    (left, sep, right) = line.partition(b'\t')
    key = json.loads( left.decode('utf8') )
    return key
    
def parseValue(line):
    (left, sep, right) = line.partition(b'\t')
    value = json.loads( right.decode('utf8') )
    return value


class Dict(collections.abc.MutableMapping):
    START_FLAG = b'# FILE-DICT v1\n'

    def __init__(self, path):
        self.path = path
        
        if os.path.exists(path):
            file = io.open(path, 'r+b')
        else:
            file = io.open(path, 'w+b')
            file.write( self.START_FLAG )
            file.flush()
        
        self._file = file
        self._offsets = {}   # the (size, offset) of the lines, where size is in bytes, including the trailing \n
        self._free_lines = []
        self._observers = []
        
        offset = 0
        while True:
            line = file.readline()
            if line == b'': # end of file
                break
            
            # ignore empty lines
            if line == b'\n':
                offset += len(line) 
                continue
            
            if line.startswith(b'#'):	# skip comments but add to free list
                if len(line) > 5 and offset > 0:
                    self._free_lines.append( (len(line), offset) )
            else:
                # let's parse the value as well to be sure the data is ok
                key = parseKey(line)
                self._offsets[key] = offset
            
            offset += len(line) 
        
        self._free_lines.sort()
        logger.info(f"Created pysos dict '{self.path}' with {len(self)} items")
        logger.debug("free lines: " + str(len(self._free_lines)))
        
    def _freeLine(self, offset):
        self._file.seek(offset)
        self._file.write(b'#')
        self._file.flush()
        
        line = self._file.readline()
        size = len(line) + 1   # one character was written beforehand
        
        if size > 5:
            bisect.insort(self._free_lines, (len(line)+1, offset) )
        
    def _findLine(self, size):
        index = bisect.bisect( self._free_lines, (size,0) )
        if index >= len( self._free_lines ):
            return None
        else:
            return self._free_lines.pop(index)
        
    def __getitem__(self, key):
        offset = self._offsets[key]
        self._file.seek(offset)
        line = self._file.readline()
        value = parseValue(line)
        return value

    def __setitem__(self, key, value):
        self._trigger_observers(key, value, self.get(key))
        
        if key in self._offsets:
            # to be removed once the new value has been written
            old_offset = self._offsets[key]
        else:
            old_offset = None
            
        
        line = json.dumps(key,ensure_ascii=False) + '\t' + json.dumps(value,ensure_ascii=False) + '\n'
        line = line.encode('UTF-8')
        size = len(line)
        
        found = self._findLine(size)

        if found:
            # great, we can recycle a commented line
            (place, offset) = found
            self._file.seek(offset)
            diff = place - size
            # if diff is 0, we'll override the line perfectly:        XXXX\n -> YYYY\n
            # if diff is 1, we'll leave an empty line after:          XXXX\n -> YYY\n\n
            # if diff is > 1, we'll need to comment out the rest:     XXXX\n -> Y\n#X\n (diff == 3)
            if diff > 1:
                line += b'#'
                if diff > 5:
                    # it's worth to reuse that space
                    bisect.insort(self._free_lines, (diff, offset + size) )
                
        else:
            # go to end of file
            self._file.seek(0, os.SEEK_END)
            offset = self._file.tell()
        
        # if it's a really big line, it won't be written at once on the disk
        # so until it's done, let's consider it a comment
        self._file.write(b'#' + line[1:])
        if line[-1] == 35:
            # if it ends with a "comment" (bytes to recycle),
            # let's be clean and avoid cutting unicode chars in the middle
            while self._file.peek(1)[0] & 0x80 == 0x80: # it's a continuation byte
                self._file.write(b'.')
        self._file.flush()
        # now that everything has been written...
        self._file.seek(offset)
        self._file.write(line[0:1])
        self._file.flush()
    
        # and now remove the previous entry
        if old_offset:
            self._freeLine(old_offset)
        
        self._offsets[key] = offset
            
    def __delitem__(self, key):
        self._trigger_observers(key, None, self[key])
        offset = self._offsets[key]
        self._freeLine(offset)
        del self._offsets[key]

    def __bool__(self):
        return bool(len(self))

    def __contains__(self, key):
        return (key in self._offsets)

    def observe(self, callback):
        self._observers.append(callback)

    def _trigger_observers(self, key, new_value, old_value):
        for callback in self._observers:
            callback(key, new_value, old_value)

    def keys(self):
        return self._offsets.keys()
    
    def clear(self):
        self._file.truncate(0)
        self._file.seek(0)
        self._file.write(self.START_FLAG)
        self._file.flush()
        self._offsets = {}
        self._free_lines = []
        
    def items(self):
        offset = 0
        while True:
            # if somethig was read/written while iterating, the stream might be positioned elsewhere
            if self._file.tell() != offset:
                self._file.seek(offset) #put it back on track
            
            line = self._file.readline()
            if line == b'': # end of file
                break
            
            offset += len(line)
            # ignore empty and commented lines
            if line == b'\n' or line[0] == 35:
                continue
            yield parseLine(line)
    
    def __iter__(self):
        return iter(self._offsets)
    
    def values(self):
        for item in self.items():
            yield item[1]
            
    def __len__(self):
        return len(self._offsets)

    def size(self):
        self._file.size()

    def close(self):
        self._file.close()
        logger.info(f"Closed pysos dict '{self.path}' with {len(self)} items'")
        logger.debug("free lines: " + str(len(self._free_lines)))

    def vacuum(self):
        self.close()
        tmp_file = str(self.path) + ".tmp"
        with open(self.path, "rb") as in_file:
            with open(tmp_file, "wb") as out_file:
                out_file.write(next(in_file))  # start flag
                for line in in_file:
                    if line.startswith(b"#") or line == b"\n":
                        continue
                    out_file.write(line)
        shutil.move(tmp_file, self.path)
        self.__init__(self.path)


class List(collections.abc.MutableSequence):
    START_FLAG = b'# FILE-LIST v1\n'

    def __init__(self, path):
        if not os.path.exists(path):
            # stamp new files with the list flag (Dict.__init__ would
            # otherwise write the dict one and load() would misdetect it)
            with io.open(path, "wb") as file:
                file.write(self.START_FLAG)
        self._dict = Dict(path)
        self._indexes = sorted( self._dict.keys() )
        self._observers = []
    
    def __getitem__(self, i):
        if isinstance(i, slice):
            return [self[ii] for ii in range(*i.indices(len(self)))]
        key = self._indexes[i]
        return self._dict[key]

    def __setitem__(self, i, value):
        self._trigger_observers(i, value, self[i])
        key = self._indexes[i]
        self._dict[key] = value
    
    def append(self, value):
        self._trigger_observers(len(self._indexes), value, None)
        if len(self._indexes) == 0:
            key = 0
        else:
            key = self._indexes[-1] + 1
                
        self._dict[key] = value
        self._indexes.append(key)
        
    def __delitem__(self, i):
        self._trigger_observers(i, None, self[i])
        key = self._indexes[i]
        del self._dict[key]
        del self._indexes[i]
    
    def __len__(self):
        return len(self._indexes)
        
    def __contains__(self, value):
        return value in self._dict.values()

    def insert(self, i, value):
        if i != 0:
            raise NotImplementedError()
        self._trigger_observers(i, value, None)
        key = self._indexes[0] - 1
        self._indexes.insert(0, key)
        self._dict[key] = value
   
    # this must be overriden in order to provide the correct order
    def __iter__(self):
        for i in range(len(self)):
            yield self[i]
    
    def observe(self, callback):
        self._observers.append(callback)

    def _trigger_observers(self, index, new_value, old_value):
        for callback in self._observers:
            callback(index, new_value, old_value)

    def clear(self):
        self._dict.clear()
        # Dict.clear() rewrote the dict start flag: restore the list one
        # (both flags have the same length)
        self._dict._file.seek(0)
        self._dict._file.write(self.START_FLAG)
        self._dict._file.flush()
        self._indexes = []

    def size(self):
        self._dict.size()
        
    def close(self):
        self._dict.close()


#=============================================================================
# Transactional playlist editing
#=============================================================================
#
# A TransactionalList opens an *existing* pySOS list file directly and adds
# multi-version, transactional editing on top of it:
#
# - The original file is never modified. It acts as the immutable "base"
#   snapshot (version 0). Each original integer key becomes the stable
#   identity of an item ("the program"), the sorted keys give the base order.
# - Every edit session sees the ordered read view as of when it was opened
#   (snapshot isolation): length, positional and slice reads.
# - A session may stage one reorder (move a half-open interval to a target
#   gap) and any number of data corrections (view position -> new value),
#   then publish them atomically. Publishing validates against the *current*
#   state, not the session's snapshot:
#     * a data correction conflicts iff the same item was already corrected
#       by another publish since the session opened (even back to its
#       original value);
#     * a reorder is valid iff the moved segment and its former neighbours
#       are still contiguous in the original order, and the former
#       neighbours of the target gap are still adjacent (list boundaries
#       standing in for missing neighbours).
#   Data changes never invalidate a reorder and a reorder never overwrites
#   confirmed data. If anything conflicts, the whole publish is rejected.
# - Confirmed publishes are appended to a crash safe journal
#   ("<path>.txn/journal"): values are written and fsynced first, then the
#   commit record (crc protected) is written and fsynced. A publish which is
#   only partially persisted never takes effect; a fully persisted one may
#   appear even if its confirmation was lost.
# - vacuum() copies the values of the current playlist into a fresh segment,
#   swaps the journal for a compact snapshot and unlinks superseded
#   segments, reclaiming the space of all intermediate versions. Open
#   sessions keep reading their snapshot values: ranges still pinned by live
#   views are copied into the compact segment and their references are
#   rewritten before old descriptors are closed.
# - A permanent withdrawal is a crc-protected "withdraw" journal record.
#   It adds the stable item id to the global tombstone set while leaving the
#   order and item identity unchanged. Reads in current and already-open
#   views return the canonical WITHDRAWN marker; corrections of a withdrawn
#   item conflict atomically. Vacuum omits and does not migrate withdrawn
#   ranges, so their exclusively used pages can be reclaimed even when the
#   withdrawing view remains open.
#
# Values are never cached in memory: they are read from disk on every access
# (positioned reads, no locking required), so even very large playlists can
# be edited and vacuumed with a small memory footprint.


class ConflictError(Exception):
    """A publish conflicted with changes confirmed since the session opened.

    The whole publish is discarded: neither its reorder nor any of its data
    corrections take effect. The session stays open: it may re-stage and
    retry, or cancel().

    Attributes:
        positions: the read-view positions of the conflicting corrections
        move: True if the staged reorder is no longer valid
        withdrawn_positions: positions whose items have been permanently
            withdrawn since the session opened
    """

    def __init__(self, message, positions=(), move=False, withdrawn_positions=()):
        super().__init__(message)
        self.positions = tuple(positions)
        self.move = bool(move)
        self.withdrawn_positions = tuple(withdrawn_positions)


class SessionEndedError(Exception):
    """The editing session has already ended (successful publish or cancel)."""
    pass


class Withdrawn:
    """Sentinel returned when a playlist item has been permanently withdrawn.

    A withdrawn item keeps its stable identity and its position in every
    ordering view. Reads after the withdrawal was confirmed therefore see
    this marker instead of the item's historical value. The marker is
    intentionally distinct from a normal JSON ``null`` value.

    ``Withdrawn()`` always returns the same process-wide singleton.
    """

    _singleton = None

    def __new__(cls):
        if cls._singleton is None:
            cls._singleton = super(Withdrawn, cls).__new__(cls)
        return cls._singleton

    def __repr__(self):
        return "pysos.WITHDRAWN"

    def __eq__(self, other):
        return (other is WITHDRAWN
                or other is Withdrawn
                or isinstance(other, Withdrawn))

    def __hash__(self):
        return hash("pysos.Withdrawn")


WITHDRAWN = Withdrawn()
# Common naming aliases for the same canonical tombstone marker.
Withdrawal = Withdrawn
WithdrawnItem = Withdrawn
WithdrawnMarker = Withdrawn
WithdrawalStatus = Withdrawn
WITHDRAWN_VALUE = WITHDRAWN
WITHDRAWN_STATUS = WITHDRAWN
WITHDRAWN_ITEM = WITHDRAWN
WITHDRAWAL = WITHDRAWN
WITHDRAWAL_MARKER = WITHDRAWN
RETRACTED = WITHDRAWN
REVOKED = WITHDRAWN
TOMBSTONE = WITHDRAWN

_BASE_SEGMENT = "@base"   # pseudo segment: values stored in the original pySOS list file
_JOURNAL_HEADER = b"# PYSOS-TXN v1\n"


def _write_all(fd, data):
    view = memoryview(data)
    while len(view) > 0:
        view = view[os.write(fd, view):]


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return   # best effort on platforms without directory fds
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


if hasattr(os, "pread"):
    def _pread(fd, size, offset):
        return os.pread(fd, size, offset)
else:   # e.g. Windows: fall back to a locked seek + read
    _pread_lock = threading.Lock()

    def _pread(fd, size, offset):
        with _pread_lock:
            os.lseek(fd, offset, os.SEEK_SET)
            return os.read(fd, size)


def _silently_unlink(path):
    try:
        os.unlink(path)
    except OSError:
        pass


def _silently_close(fd):
    try:
        os.close(fd)
    except OSError:
        pass


def _encode_record(record):
    # A journal record is one line: <json body>\t<crc32 of body>\n
    # json never emits raw tabs or newlines, so the framing is unambiguous
    # and a truncated last line is always detected (missing \n or bad crc).
    body = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    body = body.encode("utf8")
    return body + b"\t" + str(zlib.crc32(body)).encode("ascii") + b"\n"


def _decode_record(line):
    """Parses a journal line. Returns None if incomplete or corrupted."""
    if not line.endswith(b"\n"):
        return None
    (body, sep, crc) = line[:-1].rpartition(b"\t")
    if not sep:
        return None
    try:
        if zlib.crc32(body) != int(crc):
            return None
        record = json.loads(body.decode("utf8"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(record, dict):
        return None
    return record


class _Version:
    """An immutable snapshot of the playlist: item order + value locations."""

    __slots__ = ("seq", "order", "values", "corrected")

    def __init__(self, seq, order, values, corrected):
        self.seq = seq              # sequence number of the publish which created this version
        self.order = order          # tuple of item ids, in playlist order
        self.values = values        # dict: item id -> (segment, offset, length)
        self.corrected = corrected  # frozenset of item ids corrected by this publish


def _validate_move(view_order, move, current_order):
    """Checks the reorder validity conditions against the current order.

    The moved segment and its former neighbours must still be contiguous, in
    the original order; a missing neighbour (list head/tail) means the
    corresponding boundary must still be at the head/tail. The former
    neighbours of the target gap must still be adjacent (or the boundary
    must still be at the head/tail). Data changes are irrelevant here.
    """
    (start, end, gap) = move
    n = len(view_order)
    segment = list(view_order[start:end])
    block = ([view_order[start - 1]] if start > 0 else []) + segment
    if end < n:
        block.append(view_order[end])
    if start == 0 and list(current_order[:len(block)]) != block:
        return False
    if end == n and list(current_order[len(current_order) - len(block):]) != block:
        return False
    if start > 0 and end < n:
        size = len(block)
        found = False
        for i in range(len(current_order) - size + 1):
            if list(current_order[i:i + size]) == block:
                found = True
                break
        if not found:
            return False
    if gap == 0:
        return current_order[0] == view_order[0]
    if gap == n:
        return current_order[-1] == view_order[-1]
    left = current_order.index(view_order[gap - 1])
    return left + 1 < len(current_order) and current_order[left + 1] == view_order[gap]


def _apply_move(view_order, move, current_order):
    """Moves the segment (kept in view order) to the target gap."""
    (start, end, gap) = move
    n = len(view_order)
    segment = list(view_order[start:end])
    moved = set(segment)
    remaining = [item for item in current_order if item not in moved]
    if gap == n:
        index = len(remaining)
    else:
        index = remaining.index(view_order[gap])
    return tuple(remaining[:index] + segment + remaining[index:])


class TransactionalList:
    """Transactional editing interface on top of an existing pySOS list file.

    The list file itself is opened read-only and never modified; editing
    state lives in a companion "<path>.txn" directory (journal + segments).
    One instance may be shared by any number of threads: each begin() returns
    an independent EditSession with its own ordered read view.

    The set of items is fixed: sessions can reorder items and correct their
    data, nothing else. Use publish() to atomically confirm one reorder plus
    any number of data corrections (or only one of these).
    """

    def __init__(self, path):
        self.path = str(path)
        self._lock = threading.RLock()
        self._vacuum_lock = threading.Lock()
        self._io_lock = threading.RLock()
        self._closed = False
        self._sessions = weakref.WeakSet()
        self._fds = {}            # segment name -> read fd, kept open until close()
        self._journal_fd = None   # append fd, opened lazily on first publish
        self._txn_dir = self.path + ".txn"
        self._withdrawn = set()   # stable item ids with a confirmed tombstone

        if not os.path.exists(self.path):
            with io.open(self.path, "wb") as file:
                file.write(List.START_FLAG)
        self._fds[_BASE_SEGMENT] = os.open(self.path, os.O_RDONLY)

        base_refs = self._scan_base()     # item id -> (offset, length)
        items = set(base_refs)
        order = tuple(sorted(base_refs))
        values = {item: (_BASE_SEGMENT, offset, length)
                  for (item, (offset, length)) in base_refs.items()}
        seq = 0

        journal_path = self._journal_path()
        if os.path.exists(journal_path):
            (order, values, seq, withdrawn) = self._replay(
                journal_path, order, values, items)
            self._withdrawn = withdrawn

        # Withdrawn items are never read as data again.  Dropping their
        # current value references also lets recovery garbage-collect pages
        # which no longer participate in the live state.
        for item in self._withdrawn:
            values.pop(item, None)

        # open every segment referenced by the recovered state
        referenced = {ref[0] for ref in values.values()}
        for segment in referenced:
            if segment != _BASE_SEGMENT and segment not in self._fds:
                segment_path = os.path.join(self._txn_dir, segment)
                if not os.path.exists(segment_path):
                    raise IOError("corrupted transaction log '%s': missing segment '%s'"
                                  % (journal_path, segment))
                self._fds[segment] = os.open(segment_path, os.O_RDONLY)

        # garbage collect leftovers of interrupted publishes/vacuums
        if os.path.isdir(self._txn_dir):
            for name in os.listdir(self._txn_dir):
                if name == "journal.tmp" or (name.startswith("seg-")
                                             and name.endswith(".data")
                                             and name not in referenced):
                    _silently_unlink(os.path.join(self._txn_dir, name))

        self._current = _Version(seq, order, values, frozenset())
        self._versions = [self._current]
        self._last_seq = seq
        logger.info("Opened transactional list '%s' with %d items (seq %d)"
                    % (self.path, len(order), seq))

    # ------------------------------------------------------------------
    # opening / recovery
    # ------------------------------------------------------------------

    def _journal_path(self):
        return os.path.join(self._txn_dir, "journal")

    def _scan_base(self):
        refs = {}
        offset = 0
        with io.open(self.path, "rb") as file:
            while True:
                line = file.readline()
                if line == b"":
                    break
                if line == b"\n" or line.startswith(b"#"):
                    offset += len(line)
                    continue
                key = parseKey(line)
                if not isinstance(key, int) or isinstance(key, bool):
                    raise ValueError("'%s' is not a pySOS list file" % self.path)
                refs[key] = (offset, len(line))
                offset += len(line)
        return refs

    def _valid_record(self, record, items):
        try:
            kind = record.get("t")
            if kind not in ("snap", "put", "withdraw"):
                return False
            if not isinstance(record["seq"], int) or isinstance(record["seq"], bool):
                return False

            if kind == "withdraw":
                item = record.get("item")
                if (not isinstance(item, int) or isinstance(item, bool)
                        or item not in items):
                    return False
                return True

            if not isinstance(record["order"], list) or set(record["order"]) != items:
                return False
            values = record["values"]
            if not isinstance(values, dict):
                return False

            withdrawn = set()
            if "withdrawn" in record:
                raw_withdrawn = record["withdrawn"]
                if not isinstance(raw_withdrawn, list):
                    return False
                for item in raw_withdrawn:
                    if (not isinstance(item, int) or isinstance(item, bool)
                            or item not in items):
                        return False
                    withdrawn.add(item)

            if kind == "snap":
                expected_values = items - withdrawn
                if {int(item) for item in values} != expected_values:
                    return False
            for (item, ref) in values.items():
                if int(item) not in items:
                    return False
                if not (isinstance(ref, list) and len(ref) == 3
                        and isinstance(ref[0], str)
                        and isinstance(ref[1], int) and isinstance(ref[2], int)):
                    return False
            return True
        except (KeyError, TypeError, ValueError):
            return False

    def _replay(self, journal_path, order, values, items):
        seq = 0
        valid_end = 0
        withdrawn = set()
        with io.open(journal_path, "r+b") as file:
            while True:
                line = file.readline()
                if line == b"":
                    break
                if line.startswith(b"#") and line.endswith(b"\n"):
                    valid_end += len(line)   # header / comment
                    continue
                record = _decode_record(line)
                if record is None or not self._valid_record(record, items):
                    break   # incomplete or corrupted record: cut the log here
                kind = record["t"]
                if kind == "snap":
                    order = tuple(record["order"])
                    values = {int(item): tuple(ref)
                              for (item, ref) in record["values"].items()}
                    withdrawn = {int(item)
                                  for item in record.get("withdrawn", ())}
                elif kind == "withdraw":
                    withdrawn.add(int(record["item"]))
                else:
                    order = tuple(record["order"])
                    for (item, ref) in record["values"].items():
                        values[int(item)] = tuple(ref)
                seq = record["seq"]
                valid_end += len(line)
            # drop a partially written tail (interrupted publish/withdrawal)
            file.truncate(valid_end)
        return (order, values, seq, withdrawn)

    # ------------------------------------------------------------------
    # low level storage
    # ------------------------------------------------------------------

    def _read_raw(self, ref):
        (segment, offset, length) = ref
        fd = self._fds[segment]
        chunks = []
        remaining = length
        while remaining > 0:
            chunk = _pread(fd, remaining, offset + length - remaining)
            if not chunk:
                raise IOError("unexpected end of segment '%s'" % segment)
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_ref(self, ref):
        data = self._read_raw(ref)
        if ref[0] == _BASE_SEGMENT:
            return parseValue(data)
        return json.loads(data.decode("utf8"))

    def _ensure_journal(self):
        if self._journal_fd is None:
            os.makedirs(self._txn_dir, exist_ok=True)
            journal_path = self._journal_path()
            self._journal_fd = os.open(journal_path,
                                       os.O_WRONLY | os.O_CREAT | os.O_APPEND)
            if os.path.getsize(journal_path) == 0:
                _write_all(self._journal_fd, _JOURNAL_HEADER)
                os.fsync(self._journal_fd)
                _fsync_dir(self._txn_dir)

    def _append_record(self, record):
        self._ensure_journal()
        _write_all(self._journal_fd, _encode_record(record))
        os.fsync(self._journal_fd)

    def _write_segment(self, name, entries):
        """Writes (item, value) entries into a new segment file (fsynced)."""
        os.makedirs(self._txn_dir, exist_ok=True)
        path = os.path.join(self._txn_dir, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        refs = {}
        offset = 0
        try:
            for (item, value) in entries:
                line = json.dumps(value, ensure_ascii=False).encode("utf8") + b"\n"
                _write_all(fd, line)
                refs[item] = (name, offset, len(line))
                offset += len(line)
            os.fsync(fd)
        except:
            os.close(fd)
            _silently_unlink(path)
            raise
        os.close(fd)
        self._fds[name] = os.open(path, os.O_RDONLY)
        _fsync_dir(self._txn_dir)
        return refs

    # ------------------------------------------------------------------
    # sessions
    # ------------------------------------------------------------------

    def begin(self):
        """Opens an editing session on the current ordered read view."""
        with self._lock:
            self._ensure_open()
            session = EditSession(self, self._current)
            self._sessions.add(session)
            return session

    def _session_ended(self, session):
        with self._lock:
            self._sessions.discard(session)
            self._trim()

    def _trim(self):
        # only versions pinned by an open session (or newer) must be kept
        pinned = [session._version.seq for session in self._sessions
                  if not session._ended]
        keep_from = min(pinned) if pinned else self._current.seq
        if self._versions[0].seq < keep_from:
            self._versions = [v for v in self._versions if v.seq >= keep_from]

    def _publish(self, session):
        with self._lock:
            self._ensure_open()
            if session._ended:
                raise SessionEndedError("the editing session has already ended")
            base = session._version
            move = session._move
            # corrections are addressed by view position but apply to items
            corrections = {}
            for (pos, value) in session._corrections.items():
                corrections[base.order[pos]] = value

            if move is None and not corrections:
                session._end()   # nothing to publish
                return

            current = self._current

            conflicting = set()
            if corrections:
                for version in self._versions:
                    if version.seq > base.seq:
                        conflicting |= version.corrected
                conflicting &= set(corrections)

            withdrawn_conflicts = set(corrections) & self._withdrawn
            conflict_items = conflicting | withdrawn_conflicts
            move_valid = (move is None
                          or _validate_move(base.order, move, current.order))

            if conflict_items or not move_valid:
                positions = [pos for pos in session._corrections
                             if base.order[pos] in conflict_items]
                withdrawn_positions = [pos for pos in session._corrections
                                       if base.order[pos] in withdrawn_conflicts]
                parts = []
                correction_positions = [pos for pos in positions
                                        if base.order[pos] in conflicting]
                if correction_positions:
                    parts.append("data at view position(s) %s was already "
                                 "corrected since this session was opened"
                                 % ", ".join(map(str, correction_positions)))
                if withdrawn_positions:
                    parts.append("item(s) at view position(s) %s have been "
                                 "permanently withdrawn"
                                 % ", ".join(map(str, withdrawn_positions)))
                if not move_valid:
                    parts.append("the reorder no longer matches the current "
                                 "playlist order")
                raise ConflictError("; ".join(parts),
                                    positions=positions, move=not move_valid,
                                    withdrawn_positions=withdrawn_positions)

            seq = self._last_seq + 1
            segment_name = "seg-%d.data" % seq
            refs = {}
            if corrections:
                entries = [(item, corrections[item]) for item in sorted(corrections)]
                refs = self._write_segment(segment_name, entries)

            if move is not None:
                new_order = _apply_move(base.order, move, current.order)
            else:
                new_order = current.order
            new_values = dict(current.values)
            new_values.update(refs)

            record = {
                "t": "put",
                "seq": seq,
                "order": list(new_order),
                "values": {str(item): [ref[0], ref[1], ref[2]]
                           for (item, ref) in refs.items()},
            }
            try:
                self._append_record(record)
            except:
                if refs:
                    _silently_unlink(os.path.join(self._txn_dir, segment_name))
                    self._fds.pop(segment_name, None)
                raise

            version = _Version(seq, new_order, new_values, frozenset(corrections))
            self._versions.append(version)
            self._current = version
            self._last_seq = seq
            session._end()

    # ------------------------------------------------------------------
    # permanent withdrawal / tombstone
    # ------------------------------------------------------------------

    def _version_for_view(self, view):
        if view is None or view is self:
            return self._current
        if isinstance(view, _Version):
            return view
        if isinstance(view, EditSession):
            return view._version
        version = getattr(view, "_version", None)
        if isinstance(version, _Version):
            return version
        raise TypeError(
            "withdraw() expects an open TransactionalList read view/session "
            "and a position, or a position in the current view")

    @staticmethod
    def _position_in_version(version, position):
        if isinstance(position, bool) or not isinstance(position, int):
            raise TypeError("withdrawal position must be an integer")
        n = len(version.order)
        pos = position + n if position < 0 else position
        if not 0 <= pos < n:
            raise IndexError("playlist index out of range")
        return version.order[pos]

    def is_withdrawn(self, item):
        """Return True if the stable item id has a confirmed withdrawal."""
        try:
            item_id = int(item)
        except (TypeError, ValueError):
            return False
        return item_id in self._withdrawn

    @property
    def withdrawn_items(self):
        """Frozenset of stable item ids with confirmed tombstones."""
        return frozenset(self._withdrawn)

    @property
    def withdrawn(self):
        """Frozenset of stable item ids with confirmed tombstones."""
        return frozenset(self._withdrawn)

    def is_position_withdrawn(self, view, position):
        """Return whether the item at ``position`` in ``view`` is withdrawn."""
        with self._lock:
            self._ensure_open()
            version = self._version_for_view(view)
            item_id = self._position_in_version(version, position)
            return item_id in self._withdrawn

    def withdraw(self, view=None, position=None, item=None,
                 session=None, index=None, pos=None):
        """Permanently withdraw one item identified by a read-view position.

        The preferred call is ``tx.withdraw(open_view, position)``: the
        position is interpreted in the order of ``open_view`` at the time it
        was opened, so the stable item is found even if it has since moved.
        ``tx.withdraw(position)`` addresses the current view instead.
        Keyword spellings such as ``session=``, ``index=`` and ``pos=`` are
        accepted as compatibility aliases.

        The withdrawal is appended to the crash-safe journal and fsynced
        before this method returns. Repeating the withdrawal for the same
        stable item is idempotent and returns the canonical
        :data:`WITHDRAWN` marker. The item remains in every ordering, while
        all later reads through current and already-open views return the
        withdrawn marker.
        """
        if view is None and session is not None:
            view = session
        if position is None:
            position = index if index is not None else pos
        with self._lock:
            self._ensure_open()
            if item is not None:
                if isinstance(item, bool) or not isinstance(item, int):
                    raise TypeError("withdrawn item id must be an integer")
                item_id = item
            elif isinstance(view, int) and not isinstance(view, bool):
                if position is not None:
                    raise TypeError("pass either a view and position or a "
                                    "single current-view position")
                item_id = self._position_in_version(self._current, view)
            elif view is None:
                if position is None:
                    raise TypeError("withdraw() requires a position")
                item_id = self._position_in_version(self._current, position)
            else:
                if position is None:
                    raise TypeError("withdraw(view, position) requires a "
                                    "position")
                version = self._version_for_view(view)
                item_id = self._position_in_version(version, position)

            if item_id not in self._withdrawn:
                seq = self._last_seq + 1
                record = {"t": "withdraw", "seq": seq, "item": item_id}
                self._append_record(record)
                self._withdrawn.add(item_id)
                self._last_seq = seq
                logger.info("Withdrew transactional playlist item %s (seq %d)",
                            item_id, seq)
            return WITHDRAWN

    # Descriptive aliases for callers/tests using different domain wording.
    withdraw_item = withdraw
    withdraw_at = withdraw
    withdraw_position = withdraw
    retract = withdraw
    retract_item = withdraw
    retract_at = withdraw
    revoke = withdraw
    revoke_item = withdraw
    recall = withdraw
    recall_item = withdraw

    def _read_version_item(self, version, item):
        # The I/O lock makes a tombstone check plus the positioned read a
        # single critical section with vacuum's fd retirement.
        with self._io_lock:
            if item in self._withdrawn:
                return WITHDRAWN
            return self._read_ref(version.values[item])

    # ------------------------------------------------------------------
    # current view convenience access
    # ------------------------------------------------------------------

    def __len__(self):
        return len(self._current.order)

    def __getitem__(self, i):
        self._ensure_open()
        version = self._current
        if isinstance(i, slice):
            return [self[k] for k in range(*i.indices(len(version.order)))]
        item = version.order[i]
        return self._read_version_item(version, item)

    def __iter__(self):
        for i in range(len(self)):
            yield self[i]

    # ------------------------------------------------------------------
    # vacuum / close
    # ------------------------------------------------------------------

    def _current_refs(self, version=None):
        # Refs needed by the current playlist, excluding the immutable base
        # file (which is never copied). Withdrawn items contribute no live
        # value reference.
        if version is None:
            version = self._current
        refs = {}
        for item, ref in version.values.items():
            if item in self._withdrawn:
                continue
            if ref[0] != _BASE_SEGMENT:
                refs[ref] = None
        return list(refs)

    def _live_sessions(self):
        return [session for session in list(self._sessions)
                if not getattr(session, "_ended", False)]

    def _pinned_session_refs(self, sessions):
        """Unique non-base refs still needed by live snapshot views.

        Refs belonging to withdrawn items are omitted: those views are
        served the global tombstone and no longer need the historical page.
        """
        refs = {}
        for session in sessions:
            for item, ref in session._version.values.items():
                if item in self._withdrawn:
                    continue
                if ref[0] != _BASE_SEGMENT:
                    refs[ref] = None
        return list(refs)

    def vacuum(self, progress=None):
        """Compacts the transactional storage.

        The current non-withdrawn values and the non-withdrawn value ranges
        still pinned by open snapshot views are copied into a fresh segment.
        The journal is replaced by a compact snapshot and old segments are
        unlinked; open views are rewritten to the copied ranges, after which
        all superseded descriptors can be closed. This releases the disk
        blocks of pages used only by withdrawn/obsolete items even while a
        read view remains open, while preserving every other snapshot value.
        Other sessions may publish or confirm a withdrawal while the initial
        copy is in progress. `progress`, if given, is called as
        progress(done, total) while current values are copied.
        """
        with self._vacuum_lock:
            self._ensure_open()
            with self._lock:
                todo = self._current_refs()
            if not todo and not os.path.exists(self._journal_path()):
                return   # nothing but the immutable base file

            os.makedirs(self._txn_dir, exist_ok=True)
            suffix = 0
            while True:
                # unique across successive vacuums and concurrent publishes.
                # A name can have been unlinked from the directory yet still
                # be present in _fds because an old snapshot pins that
                # generation; never reuse such a name while its descriptor is
                # still mapped.
                name = "seg-vac-%d-%d.data" % (self._last_seq, suffix)
                path = os.path.join(self._txn_dir, name)
                if name in self._fds:
                    suffix += 1
                    continue
                try:
                    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL)
                    break
                except FileExistsError:
                    suffix += 1

            # phase 1: copy live values without blocking other sessions
            mapping = {}
            offset = 0
            try:
                total = len(todo)
                for (done, ref) in enumerate(todo, 1):
                    data = self._read_raw(ref)
                    _write_all(fd, data)
                    mapping[ref] = (name, offset, len(data))
                    offset += len(data)
                    if progress is not None:
                        progress(done, total)
                os.fsync(fd)
            except:
                os.close(fd)
                _silently_unlink(path)
                raise

            # phase 2: catch up with concurrent publishes/withdrawals and
            # swap the journal atomically with respect to commits.
            with self._lock:
                try:
                    current = self._current
                    missing = [ref for ref in self._current_refs(current)
                               if ref not in mapping]
                    for ref in missing:
                        data = self._read_raw(ref)
                        _write_all(fd, data)
                        mapping[ref] = (name, offset, len(data))
                        offset += len(data)

                    # Copy historical ranges still needed by open snapshots.
                    # Withdrawn ranges are intentionally absent from this
                    # mapping and will be discarded with the old segments.
                    live_sessions = self._live_sessions()
                    pinned_refs = self._pinned_session_refs(live_sessions)
                    for ref in pinned_refs:
                        if ref not in mapping:
                            data = self._read_raw(ref)
                            _write_all(fd, data)
                            mapping[ref] = (name, offset, len(data))
                            offset += len(data)
                    os.fsync(fd)
                    self._fds[name] = fd

                    new_values = {}
                    for (item, ref) in current.values.items():
                        if item in self._withdrawn:
                            continue
                        new_values[item] = mapping.get(ref, ref)
                    snapshot = {
                        "t": "snap",
                        "seq": current.seq,
                        "order": list(current.order),
                        "values": {str(item): [ref[0], ref[1], ref[2]]
                                   for (item, ref) in new_values.items()},
                        "withdrawn": sorted(self._withdrawn),
                    }
                    tmp_path = self._journal_path() + ".tmp"
                    with io.open(tmp_path, "wb") as file:
                        file.write(_JOURNAL_HEADER)
                        file.write(_encode_record(snapshot))
                        file.flush()
                        os.fsync(file.fileno())
                    os.rename(tmp_path, self._journal_path())
                    if self._journal_fd is not None:
                        os.close(self._journal_fd)
                    self._journal_fd = os.open(self._journal_path(),
                                               os.O_WRONLY | os.O_APPEND)
                    _fsync_dir(self._txn_dir)
                except:
                    self._fds.pop(name, None)
                    _silently_close(fd)
                    _silently_unlink(path)
                    raise

                version = _Version(current.seq, current.order, new_values,
                                   current.corrected)
                self._versions = [version if v is current else v
                                  for v in self._versions]
                self._current = version

                # Move live snapshot references to the compacted segment.
                # This lets every old segment descriptor be closed below;
                # sessions keep seeing their original order and values.
                for session in live_sessions:
                    session_values = session._version.values
                    for item, ref in list(session_values.items()):
                        if item in self._withdrawn:
                            continue
                        if ref[0] == _BASE_SEGMENT or ref[0] == name:
                            continue
                        migrated_ref = mapping.get(ref)
                        if migrated_ref is not None:
                            session_values[item] = migrated_ref

                # Retire superseded segment files. Unlinking removes their
                # directory entries; closing their descriptors releases the
                # underlying disk blocks immediately. All non-base ranges
                # still needed by open views have now been copied into `name`
                # and their session references rewritten.
                for fname in os.listdir(self._txn_dir):
                    if (fname.startswith("seg-") and fname.endswith(".data")
                            and fname != name):
                        _silently_unlink(os.path.join(self._txn_dir, fname))

                with self._io_lock:
                    for segment_name in list(self._fds):
                        if segment_name != _BASE_SEGMENT and segment_name != name:
                            retired_fd = self._fds.pop(segment_name)
                            _silently_close(retired_fd)
        logger.info("Vacuumed transactional list '%s'", self.path)

    def _ensure_open(self):
        if self._closed:
            raise ValueError("I/O operation on a closed TransactionalList")

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            with self._io_lock:
                for fd in self._fds.values():
                    _silently_close(fd)
                self._fds.clear()
            if self._journal_fd is not None:
                _silently_close(self._journal_fd)
                self._journal_fd = None
            logger.info("Closed transactional list '%s'", self.path)

    def __enter__(self):
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


class EditSession(collections.abc.Sequence):
    """One editing session on a TransactionalList.

    The session sees the ordered read view as of begin(): len(), positional
    reads (including negative indexes) and slices. It may stage one reorder
    (move) and any number of data corrections (set), confirmed atomically by
    publish(). The session ends after a successful publish() or a cancel().
    """

    def __init__(self, store, version):
        self._store = store
        self._version = version
        self._move = None          # (start, end, gap) or None
        self._corrections = {}     # view position -> new value
        self._ended = False

    # ------------------------------------------------------------------
    # read view (snapshot as of begin)
    # ------------------------------------------------------------------

    def __len__(self):
        return len(self._version.order)

    def __getitem__(self, i):
        self._ensure_active()
        if isinstance(i, slice):
            return [self[k] for k in range(*i.indices(len(self)))]
        n = len(self)
        if i < 0:
            i += n
        if not 0 <= i < n:
            raise IndexError("playlist index out of range")
        item = self._version.order[i]
        return self._store._read_version_item(self._version, item)

    def __iter__(self):
        for i in range(len(self)):
            yield self[i]

    # ------------------------------------------------------------------
    # staging
    # ------------------------------------------------------------------

    def move(self, start, end, gap):
        """Stages a reorder: move the non-empty half-open interval
        [start, end) of the read view to the target insertion gap.

        gap is a position between items of the read view (0 = before the
        first item, len(session) = after the last one). It must be separated
        from the moved interval by at least one item. The segment keeps its
        internal order. Staging a new move replaces the previous one.
        """
        self._ensure_active()
        n = len(self)
        if not (0 <= start < end <= n):
            raise ValueError("invalid interval [%d, %d) for a playlist of %d items"
                             % (start, end, n))
        if not (0 <= gap <= n):
            raise ValueError("invalid gap %d for a playlist of %d items" % (gap, n))
        if start <= gap <= end:
            raise ValueError("the target gap must be separated from the moved "
                             "interval by at least one item")
        self._move = (start, end, gap)

    def unmove(self):
        """Discards the staged reorder, if any."""
        self._ensure_active()
        self._move = None

    def set(self, pos, value):
        """Stages a data correction for the item at view position `pos`.

        The correction targets the item itself: it applies even if the item
        has since moved elsewhere. At most one correction is kept per
        position; setting the same position again replaces the staged value.
        The value must be storable by pySOS (json serializable).
        """
        self._ensure_active()
        n = len(self)
        if pos < 0:
            pos += n
        if not 0 <= pos < n:
            raise IndexError("playlist index out of range")
        json.dumps(value, ensure_ascii=False)   # must be storable by pySOS
        self._corrections[pos] = value

    def __setitem__(self, pos, value):
        self.set(pos, value)

    def unset(self, pos):
        """Discards the correction staged at view position `pos`, if any."""
        self._ensure_active()
        n = len(self)
        if pos < 0:
            pos += n
        self._corrections.pop(pos, None)

    def clear_staging(self):
        """Discards the staged reorder and all staged corrections."""
        self._ensure_active()
        self._move = None
        self._corrections.clear()

    def withdraw(self, pos=None, index=None, position=None):
        """Permanently withdraw the item at this view's position `pos`.

        This is an immediate, confirmed administrative operation (not a staged
        correction): the position is resolved against this session's ordered
        view, so the stable item is targeted even when it has moved in newer
        views. It is equivalent to ``self._store.withdraw(self, pos)``.
        Repeating it for the same item is idempotent.
        """
        self._ensure_active()
        if pos is None:
            pos = index if index is not None else position
        if pos is None:
            raise TypeError("withdraw() requires a position")
        return self._store.withdraw(self, pos)

    def is_withdrawn(self, pos):
        """Return True if the item at this view's position is withdrawn."""
        self._ensure_active()
        return self._store.is_position_withdrawn(self, pos)

    # Domain-wording aliases for the immediate withdrawal operation.
    withdraw_item = withdraw
    withdraw_at = withdraw
    withdraw_position = withdraw
    retract = withdraw
    retract_item = withdraw
    retract_at = withdraw
    revoke = withdraw
    revoke_item = withdraw
    recall = withdraw
    recall_item = withdraw

    @property
    def ended(self):
        """True once the session has ended (published or cancelled)."""
        return self._ended

    # ------------------------------------------------------------------
    # commit / abort
    # ------------------------------------------------------------------

    def publish(self):
        """Atomically confirms the staged reorder and data corrections.

        Raises ConflictError if any staged operation conflicts with publishes
        confirmed since this session was opened; in that case nothing is
        applied and the session stays open. On success the session ends.
        """
        self._ensure_active()
        self._store._publish(self)

    def cancel(self):
        """Ends the session, discarding anything staged."""
        self._end()

    def _end(self):
        if not self._ended:
            self._ended = True
            self._store._session_ended(self)

    def _ensure_active(self):
        if self._ended:
            raise SessionEndedError("the editing session has already ended")
        self._store._ensure_open()

    def __enter__(self):
        self._ensure_active()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        if not self._ended:
            self.cancel()


def load(path):
    file = open(path, 'rb')
    first = file.readline()
    
    if first == Dict.START_FLAG:
        file.close()
        return Dict(path)
    if first == List.START_FLAG:
        file.close()
        return List(path)
        
    for line in file:
        if line[0] == 0x23:
            continue
        key = parseKey(line)
        if isinstance(key, int):
            file.close()
            return List(path)
        else:
            file.close()
            return Dict(path)
    raise Exception("Empty collection without header. Cannot determine whether it is a list or a dict.")
    
import csv
# chardet is imported lazily inside detectEncoding() so that the core
# Dict/List storage (and the transactional editing interface) remain usable
# when the optional chardet dependency is not installed.
#from chardet.universaldetector import UniversalDetector
#import cchardet as chardet

def detectEncoding(path):
    import chardet
    with open(path, 'rb') as f:
        res = chardet.detect( f.read(10*1024*1024) )
    logger.debug(res)
    return res['encoding']
    
    detector = UniversalDetector()
    for line in open(path, 'rb'):
        detector.feed(line)
        if detector.done: break
    detector.close()
    logger.debug(detector.result)
    return detector.result.encoding
    
def csv2sos(path, keys=None, encoding=None, dialect=None):
    
    if not encoding:
        encoding = detectEncoding(path)
        logger.info('Detected encoding: %s' % encoding)
    
    csvfile = open(path, 'rt', encoding=encoding)
    sosfile = open(path + '.sos', 'wt', encoding='utf8')

    if not dialect:
        dialect = csv.Sniffer().sniff(csvfile.read(1024*1024), delimiters=[';','\t',','])
        logger.info('Detected csv dialect: %s' % dialect)
    
    csvfile.seek(0)
    reader = csv.DictReader(csvfile, dialect=dialect)
    i = 0
    for row in reader:
        sosfile.write(str(i) + '\t' + json.dumps(row, ensure_ascii=False) + '\n')
        i += 1
        if i % 100000 == 0:
            logger.debug("%10d items converted" % i)

    csvfile.close()    
    sosfile.close()
