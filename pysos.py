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
#   sessions keep reading their snapshot through file descriptors which
#   stay open until close().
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
    """

    def __init__(self, message, positions=(), move=False):
        super().__init__(message)
        self.positions = tuple(positions)
        self.move = bool(move)


class SessionEndedError(Exception):
    """The editing session has already ended (successful publish or cancel)."""
    pass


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
        self._closed = False
        self._sessions = weakref.WeakSet()
        self._fds = {}            # segment name -> read fd, kept open until close()
        self._journal_fd = None   # append fd, opened lazily on first publish
        self._txn_dir = self.path + ".txn"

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
            (order, values, seq) = self._replay(journal_path, order, values, items)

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
            if record.get("t") not in ("snap", "put"):
                return False
            if not isinstance(record["seq"], int) or isinstance(record["seq"], bool):
                return False
            if not isinstance(record["order"], list) or set(record["order"]) != items:
                return False
            values = record["values"]
            if not isinstance(values, dict):
                return False
            if record["t"] == "snap" and {int(item) for item in values} != items:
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
                if record["t"] == "snap":
                    order = tuple(record["order"])
                    values = {int(item): tuple(ref)
                              for (item, ref) in record["values"].items()}
                else:
                    order = tuple(record["order"])
                    for (item, ref) in record["values"].items():
                        values[int(item)] = tuple(ref)
                seq = record["seq"]
                valid_end += len(line)
            # drop a partially written tail (interrupted publish)
            file.truncate(valid_end)
        return (order, values, seq)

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

            move_valid = (move is None
                          or _validate_move(base.order, move, current.order))

            if conflicting or not move_valid:
                positions = [pos for pos in session._corrections
                             if base.order[pos] in conflicting]
                parts = []
                if positions:
                    parts.append("data at view position(s) %s was already "
                                 "corrected since this session was opened"
                                 % ", ".join(map(str, positions)))
                if not move_valid:
                    parts.append("the reorder no longer matches the current "
                                 "playlist order")
                raise ConflictError("; ".join(parts),
                                    positions=positions, move=not move_valid)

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
        return self._read_ref(version.values[item])

    def __iter__(self):
        for i in range(len(self)):
            yield self[i]

    # ------------------------------------------------------------------
    # vacuum / close
    # ------------------------------------------------------------------

    def _current_refs(self):
        # refs needed by the current playlist, excluding the immutable base
        # file (which is never reclaimed). Open sessions keep reading their
        # own snapshots through file descriptors which stay open until
        # close(), so only the current values have to be copied.
        refs = {}
        for ref in self._current.values.values():
            if ref[0] != _BASE_SEGMENT:
                refs[ref] = None
        return list(refs)

    def vacuum(self, progress=None):
        """Compacts the transactional storage.

        The values of the current playlist are copied into a fresh segment,
        the journal is replaced by a compact snapshot and superseded
        segments are unlinked, reclaiming the space of all intermediate
        versions. Sessions opened earlier keep reading their snapshot
        undisturbed: their segment files stay open until close(). Other
        sessions may publish while the copy is in progress. `progress`, if
        given, is called as progress(done, total) while values are copied.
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
                # unique across successive vacuums and concurrent publishes
                name = "seg-vac-%d-%d.data" % (self._last_seq, suffix)
                path = os.path.join(self._txn_dir, name)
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

            # phase 2: catch up with concurrent publishes and swap the journal
            with self._lock:
                try:
                    missing = [ref for ref in self._current_refs()
                               if ref not in mapping]
                    for ref in missing:
                        data = self._read_raw(ref)
                        _write_all(fd, data)
                        mapping[ref] = (name, offset, len(data))
                        offset += len(data)
                    os.fsync(fd)
                    self._fds[name] = fd

                    current = self._current
                    new_values = {item: mapping.get(ref, ref)
                                  for (item, ref) in current.values.items()}
                    snapshot = {
                        "t": "snap",
                        "seq": current.seq,
                        "order": list(current.order),
                        "values": {str(item): [ref[0], ref[1], ref[2]]
                                   for (item, ref) in new_values.items()},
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
                    os.close(fd)
                    _silently_unlink(path)
                    raise

                version = _Version(current.seq, current.order, new_values,
                                   current.corrected)
                self._versions = [version if v is current else v
                                  for v in self._versions]
                self._current = version

                # retire superseded segments. The file descriptors stay open
                # so sessions opened before the vacuum can keep reading their
                # snapshot; the disk space is reclaimed by the unlink.
                for fname in os.listdir(self._txn_dir):
                    if (fname.startswith("seg-") and fname.endswith(".data")
                            and fname != name):
                        _silently_unlink(os.path.join(self._txn_dir, fname))
        logger.info("Vacuumed transactional list '%s'", self.path)

    def _ensure_open(self):
        if self._closed:
            raise ValueError("I/O operation on a closed TransactionalList")

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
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
        return self._store._read_ref(self._version.values[item])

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
