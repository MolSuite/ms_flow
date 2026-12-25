"""Append-only containers of shards: an Arrow IPC stream plus a small index beside it."""
from __future__ import annotations

import json
import os
import zlib
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

from ms_flow.core.data.shard import zstd_level

FORMAT = "ms_flow-container-arrows-v1"
KEY = b"ms_flow.container"
SHARD = b"ms_flow.shard"
SHARD_LIMIT = 512 << 20  # bytes of one encoded shard
BLOCK = 8 << 20  # most that a raw append holds in memory at once
META_LIMIT = 16 << 10  # of a shard's `meta`, repeated in the data beside its first batch
_INDEX = pa.schema([
    ("shard", pa.uint32()), ("offset", pa.uint64()), ("length", pa.uint64()), ("crc", pa.uint32()),
    ("n_batches", pa.uint32()), ("base_id", pa.uint64()), ("slot_count", pa.uint64()),
    ("n_records", pa.uint32()), ("n_dropped", pa.uint32()), ("scope", pa.int64()), ("origin", pa.int64()),
    ("part", pa.string()), ("meta", pa.string()), ("present", pa.binary()), ("retired", pa.bool_()),
    # A number per shard the app may give (its rows' lowest and highest of one value): a reader
    # skips the shards that cannot hold what it looks for. Null: not given, always read.
    ("stat_min", pa.float64()), ("stat_max", pa.float64()),
    # Per batch of the shard: (offset in the shard, the app's first value, crc) as int64 triples,
    # so a reader takes only the batches it needs. Null: read the shard whole.
    ("batches", pa.binary()),
])
_REQUIRED = ("n_batches", "n_records", "base_id", "slot_count")
_ATTRS = ("base_id", "slot_count", "n_records", "n_dropped", "scope", "origin", "part", "meta", "present",
          "stat_min", "stat_max", "batches")


class Damaged(ValueError):
    """What is on disk is not what was committed. Nothing was cut."""


def _read_options(fields=None):
    return ipc.IpcReadOptions(use_threads=False, included_fields=fields)


def _write_options():
    return ipc.IpcWriteOptions(compression=pa.Codec("zstd", compression_level=zstd_level()), use_threads=False)


def index_path(path) -> Path:
    return Path(f"{path}.index")


def _sync(file) -> None:
    file.flush()
    try:
        import fcntl

        if hasattr(fcntl, "F_FULLFSYNC"):  # macOS: fsync does not reach the platter there
            fcntl.fcntl(file.fileno(), fcntl.F_FULLFSYNC)
            return
    except (ImportError, OSError):
        pass
    getattr(os, "fdatasync", os.fsync)(file.fileno())


def _sync_dir(folder) -> None:
    if os.name == "nt":
        return
    fd = os.open(folder, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write(file, data) -> None:
    view = memoryview(data)
    while len(view):  # a raw write may write part of it
        done = file.write(view)
        view = view[done:]


def _fill(file, path, offset: int, view) -> None:
    file.seek(offset)
    got = 0
    while got < len(view):
        n = file.readinto(view[got:])
        if not n:
            raise Damaged(f"{path}: committed data is missing at {offset + got}")
        got += n


def _pread(path, offset: int, size: int) -> bytearray:
    out = bytearray(size)
    with open(path, "rb", buffering=0) as file:
        _fill(file, path, offset, memoryview(out))
    return out


def _blocks(path, row):
    """A shard's bytes in blocks of at most BLOCK. Fails at the end if they are not what was committed."""
    crc, left = 0, row["length"]
    buffer = bytearray(min(BLOCK, left))
    with open(path, "rb", buffering=0) as file:
        while left:
            view = memoryview(buffer)[: min(BLOCK, left)]
            _fill(file, path, row["offset"] + row["length"] - left, view)
            crc = zlib.crc32(view, crc)
            left -= len(view)
            yield view
    if crc != row["crc"]:
        raise Damaged(f"{path}: shard {row['shard']} fails its checksum")


def check_schema(schema) -> None:
    def walk(kind):
        if pa.types.is_dictionary(kind):
            raise ValueError("dictionary columns cannot be appended")
        if isinstance(kind, pa.ExtensionType):
            walk(kind.storage_type)
            return
        if pa.types.is_map(kind):
            walk(kind.key_type)
            walk(kind.item_type)
        elif pa.types.is_list(kind) or pa.types.is_large_list(kind) or pa.types.is_fixed_size_list(kind):
            walk(kind.value_type)
        elif pa.types.is_struct(kind) or pa.types.is_union(kind):
            for at in range(kind.num_fields):
                walk(kind.field(at).type)

    for field in schema:
        walk(field.type)


def encode(schema, batches, attrs: dict, *, compress: bool = True, batch_min=None) -> tuple[dict, bytes]:
    """One shard as the messages a container holds (no schema, no end of stream), with its
    attributes completed (`n_batches`). Both go to `Appender.commit`. ``batch_min``: the app's
    first value of each batch (sorted): the shard then keeps where each batch starts
    (`read_batches`)."""
    if not batches:
        batches = [pa.RecordBatch.from_arrays([pa.array([], field.type) for field in schema], schema=schema)]
    attrs = {name: attrs.get(name) for name in _ATTRS}
    if len((attrs["meta"] or "").encode()) > META_LIMIT:
        raise ValueError("a shard's meta is for a few facts, not for data")
    attrs["n_dropped"] = attrs["n_dropped"] or 0
    attrs["n_batches"] = len(batches)
    stamp = {**attrs, "present": attrs["present"].hex() if attrs["present"] is not None else None}
    out = pa.BufferOutputStream()
    options = _write_options() if compress else ipc.IpcWriteOptions(use_threads=False)
    ends = []
    with ipc.new_stream(out, schema, options=options) as writer:
        for at, batch in enumerate(batches):
            # on the first batch: what rebuilds the index if it is lost
            writer.write_batch(batch, custom_metadata={SHARD: json.dumps(stamp)} if at == 0 else None)
            ends.append(out.tell())
    head = schema.serialize().size
    stream = out.getvalue()
    data = stream.slice(head, stream.size - head - 8).to_pybytes()  # 8: the end of stream
    if batch_min is not None:
        if len(batch_min) != len(batches):
            raise ValueError("batch_min needs a value per batch")
        starts = [0, *(end - head for end in ends[:-1])]
        stops = [*starts[1:], len(data)]
        attrs["batches"] = np.array([(a, int(m), zlib.crc32(data[a:b])) for a, m, b in zip(starts, batch_min, stops)],
                                    np.int64).tobytes()
    if len(data) > SHARD_LIMIT:
        raise ValueError(f"a shard is at most {SHARD_LIMIT >> 20} MiB, this one is {len(data) >> 20} MiB")
    return attrs, data


def _save_index(path: Path, info: dict, rows, durable: bool = True) -> None:
    """``rows``: the index as an Arrow table, or a list of row dicts. ``durable``: synced to disk
    (`Appender`)."""
    if not isinstance(rows, pa.Table):
        rows = pa.Table.from_pylist(rows, schema=_INDEX)
    table = rows.replace_schema_metadata({KEY: json.dumps(info).encode()})
    out = pa.BufferOutputStream()
    with ipc.new_stream(out, table.schema, options=_write_options()) as writer:
        writer.write_table(table)
    data = out.getvalue().to_pybytes()
    target = index_path(path)
    tmp = target.with_name(target.name + ".tmp")
    with open(tmp, "wb") as file:
        _write(file, data + zlib.crc32(data).to_bytes(4, "little"))
        if durable:
            _sync(file)
    os.replace(tmp, target)  # the commit
    if durable:
        _sync_dir(target.parent)


def read_index(path) -> tuple[dict, list[dict]]:
    info, table = read_index_table(path)
    return info, table.to_pylist()


_INDEX_CACHE_LOCK = __import__("threading").Lock()
_INDEX_CACHE = __import__("collections").OrderedDict()
_INDEX_CACHE_MAX = 64


def read_index_table(path) -> tuple[dict, pa.Table]:
    """The index as it is stored: an Arrow table, never Python rows.

    Uses a bounded stat-validated cache keyed by ``(path, st_ino, st_mtime_ns, st_size)``
    so repeated reads on the same container avoid re-reading and decompressing ``.arrows.index``.
    """
    idx = index_path(path)
    st = idx.stat()
    key = (os.fspath(idx), st.st_ino, st.st_mtime_ns, st.st_size)
    with _INDEX_CACHE_LOCK:
        hit = _INDEX_CACHE.get(key)
        if hit is not None:
            _INDEX_CACHE.move_to_end(key)
            return dict(hit[0]), hit[1]
    info, table = parse_index(idx.read_bytes(), path)
    with _INDEX_CACHE_LOCK:
        _INDEX_CACHE[key] = (info, table)
        _INDEX_CACHE.move_to_end(key)
        while len(_INDEX_CACHE) > _INDEX_CACHE_MAX:
            _INDEX_CACHE.popitem(last=False)
    return dict(info), table


def parse_index(data: bytes, path="an index") -> tuple[dict, pa.Table]:
    """An index from its bytes (one read on another host): its crc checked."""
    if len(data) <= 4 or zlib.crc32(data[:-4]) != int.from_bytes(data[-4:], "little"):
        raise Damaged(f"{path}: damaged index")
    table = ipc.open_stream(data[:-4], options=_read_options()).read_all()
    info = json.loads(table.schema.metadata[KEY])
    if info.get("format") != FORMAT:
        raise ValueError(f"{path}: unsupported container format {info.get('format')!r}")
    table = table.replace_schema_metadata(None).combine_chunks()
    for field in _INDEX:  # an index from before a column was added: null there
        if field.name not in table.column_names:
            table = table.append_column(field, pa.nulls(table.num_rows, field.type))
    return info, table.select(_INDEX.names)


def index_end(info: dict, table: pa.Table) -> int:
    """Where the next shard goes: past the head and every committed shard."""
    if not table.num_rows:
        return info["head_length"]
    return max(info["head_length"], pc.max(pc.add(table["offset"], table["length"])).as_py())


def read_head(path, info) -> bytearray:
    head = _pread(path, 0, info["head_length"])
    if zlib.crc32(head) != info["head_crc"]:
        raise Damaged(f"{path}: damaged schema")
    return head


def read_raw(path, row) -> bytearray:
    data = _pread(path, row["offset"], row["length"])
    if zlib.crc32(data) != row["crc"]:
        raise Damaged(f"{path}: shard {row['shard']} fails its checksum")
    return data


def _fields(head, path, columns):
    if columns is None:
        return None
    schema = ipc.read_schema(ipc.read_message(head))
    fields = sorted(schema.get_field_index(name) for name in columns)
    if fields and fields[0] < 0:
        raise KeyError(f"{path}: no such column among {columns}")
    return fields


def _fill_fd(fd: int, path, offset: int, view) -> None:
    got = 0
    while got < len(view):
        if hasattr(os, "preadv"):
            n = os.preadv(fd, [view[got:]], offset + got)
        else:
            chunk = os.pread(fd, len(view) - got, offset + got)
            n = len(chunk)
            view[got:got + n] = chunk
        if not n:
            raise Damaged(f"{path}: committed data is missing at {offset + got}")
        got += n


def iter_tables(path, info, rows, columns=None, max_bytes=64 << 20, *, head=None, fd: int | None = None):
    """These shards, in the order given, as tables of contiguous segments of at most `max_bytes`
    of stored bytes (a shard over it goes alone). Memory stays near one segment."""
    if head is None:
        head = read_head(path, info)
    fields = _fields(head, path, columns)
    rows, at = list(rows), 0
    while at < len(rows):
        end, size = at + 1, rows[at]["length"]
        while end < len(rows) and size + rows[end]["length"] <= max_bytes:
            size += rows[end]["length"]
            end += 1
        body, put = bytearray(len(head) + size), len(head)
        body[:put] = head
        view = memoryview(body)
        if fd is not None:
            run = at
            while run < end:
                stop = run + 1
                while stop < end and rows[stop]["offset"] == rows[stop - 1]["offset"] + rows[stop - 1]["length"]:
                    stop += 1
                _fill_fd(fd, path, rows[run]["offset"], view[put:put + sum(row["length"] for row in rows[run:stop])])
                for row in rows[run:stop]:
                    if zlib.crc32(view[put:put + row["length"]]) != row["crc"]:
                        raise Damaged(f"{path}: shard {row['shard']} fails its checksum")
                    put += row["length"]
                run = stop
        else:
            with open(path, "rb", buffering=0) as file:
                run = at
                while run < end:  # shards next to each other on disk: one read (a seek costs on NFS/Lustre)
                    stop = run + 1
                    while stop < end and rows[stop]["offset"] == rows[stop - 1]["offset"] + rows[stop - 1]["length"]:
                        stop += 1
                    _fill(file, path, rows[run]["offset"], view[put:put + sum(row["length"] for row in rows[run:stop])])
                    for row in rows[run:stop]:
                        if zlib.crc32(view[put:put + row["length"]]) != row["crc"]:
                            raise Damaged(f"{path}: shard {row['shard']} fails its checksum")
                        put += row["length"]
                    run = stop
        table = ipc.open_stream(view, options=_read_options(fields)).read_all()
        if table.num_rows != sum(row["n_records"] + row["n_dropped"] for row in rows[at:end]):
            raise Damaged(f"{path}: not the rows the index says")
        yield table if columns is None else table.select(columns)
        at = end


def batch_marks(row) -> np.ndarray | None:
    """``(offset, first value, crc)`` per batch of a shard, or None (read it whole)."""
    return None if row.get("batches") is None else np.frombuffer(row["batches"], np.int64).reshape(-1, 3)


def read_batches(path, info, row, picks, columns=None, *, head=None) -> pa.Table:
    """Batches ``picks`` (sorted positions) of one shard, each checked against its own crc: one
    read per run of neighbours, nothing else of the shard read or decoded."""
    marks = batch_marks(row)
    if head is None:
        head = read_head(path, info)
    fields = _fields(head, path, columns)
    starts = marks[:, 0]
    stops = np.append(starts[1:], row["length"])
    picks = np.asarray(picks)
    cut = np.flatnonzero(np.diff(picks) != 1) + 1  # runs of neighbouring batches
    size = int((stops[picks] - starts[picks]).sum())
    body = bytearray(len(head) + size)
    body[:len(head)] = head
    view, put = memoryview(body), len(head)
    with open(path, "rb", buffering=0) as file:
        for run in np.split(picks, cut):
            a, b = int(starts[run[0]]), int(stops[run[-1]])
            _fill(file, path, row["offset"] + a, view[put:put + b - a])
            for j in run:
                n = int(stops[j] - starts[j])
                if zlib.crc32(view[put:put + n]) & 0xFFFFFFFF != int(marks[j, 2]):
                    raise Damaged(f"{path}: shard {row['shard']} batch {int(j)} fails its checksum")
                put += n
    table = ipc.open_stream(view, options=_read_options(fields)).read_all()
    return table if columns is None else table.select(columns)


def read_table(path, info, rows, columns=None, *, head=None, fd: int | None = None) -> pa.Table:
    """These shards as one table, in the order given."""
    tables = list(iter_tables(path, info, rows, columns, head=head, fd=fd))
    if tables:
        return pa.concat_tables(tables)
    if head is None:
        head = read_head(path, info)
    table = ipc.open_stream(head, options=_read_options(_fields(head, path, columns))).read_all()
    return table if columns is None else table.select(columns)


def move(tmp, path, durable: bool = True) -> None:
    """Publish a container written under another name: the data, then its index."""
    os.replace(tmp, path)
    os.replace(index_path(tmp), index_path(path))
    if durable:
        _sync_dir(Path(path).parent)


class Appender:
    """The one writer of a container. Whoever creates one holds the container's lock. Not
    ``durable``: nothing is synced to disk, for a part the parent copies into a container (I12),
    whose commit is what a crash must not lose; a lost part is a task done again."""

    def __init__(self, path, durable: bool = True):
        self.path, self._broken, self.durable = Path(path), None, durable
        self.info, self.index = read_index_table(self.path)
        self._rows = None
        self.head = read_head(self.path, self.info)
        self.end = index_end(self.info, self.index)
        size = os.path.getsize(self.path)
        if size < self.end:
            raise Damaged(f"{self.path}: shorter than what was committed")
        if size > self.end:  # only what no index ever named
            with open(self.path, "r+b") as file:
                file.truncate(self.end)
                _sync(file)

    @classmethod
    def create(cls, path, schema, app: dict | None = None, durable: bool = True) -> "Appender":
        check_schema(schema)
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        head = schema.serialize().to_pybytes()
        with open(path, "xb") as file:
            _write(file, head)
            if durable:
                _sync(file)
        _save_index(path, {"format": FORMAT, "head_length": len(head), "head_crc": zlib.crc32(head),
                           "app": app or {}}, [], durable)
        return cls(path, durable)

    @property
    def rows(self) -> list[dict]:
        """The index as Python rows, built on demand: the commit path never needs them."""
        if self._rows is None:
            self._rows = self.index.to_pylist()
        return self._rows

    def commit(self, shards) -> list[int]:
        """`(attrs, data)` of any number of shards, as one commit; their indices here. `attrs` come
        from `encode`; `data` is its bytes, or an iterable of blocks."""
        if self._broken is not None:
            raise RuntimeError(f"{self.path}: reopen it, the last commit failed") from self._broken
        added, at, reading = [], self.end, False
        try:
            with open(self.path, "r+b") as file:
                file.seek(at)
                source = iter(shards)
                while True:
                    reading = True
                    item = next(source, None)
                    reading = False
                    if item is None:
                        break
                    attrs, data = item
                    missing = [name for name in _REQUIRED if attrs.get(name) is None]
                    if missing:
                        reading = True  # the caller's mistake: the container stays as it was
                        raise ValueError(f"shard attributes lack {missing}: use `encode`")
                    row = {name: attrs.get(name) for name in _INDEX.names}
                    length = crc = 0
                    blocks = iter([data] if isinstance(data, (bytes, bytearray, memoryview)) else data)
                    while True:
                        reading = True  # a block of a part that cannot be read is the caller's, not ours
                        block = next(blocks, None)
                        reading = False
                        if block is None:
                            break
                        _write(file, block)
                        crc, length = zlib.crc32(block, crc), length + len(block)
                    row.update(shard=self.index.num_rows + len(added), offset=at, length=length, crc=crc,
                               retired=False, n_dropped=attrs.get("n_dropped") or 0)
                    added.append(row)
                    at += length
                if not added:
                    return []
                if self.durable:
                    _sync(file)
            table = pa.concat_tables([self.index, pa.Table.from_pylist(added, schema=_INDEX)]).combine_chunks()
            _save_index(self.path, self.info, table, self.durable)
        except BaseException as error:
            if reading:  # the caller's shard was unreadable: this container is as it was
                try:
                    os.truncate(self.path, self.end)
                except OSError as failed:
                    self._broken = failed
            else:
                self._broken = error
            raise
        self.index, self._rows = table, None
        self.end = at
        return [row["shard"] for row in added]

    def append(self, parts) -> list[int]:
        """Every live shard of these containers, copied as bytes: nothing is decoded."""
        found = []
        mine = ipc.read_schema(ipc.read_message(self.head))
        for part in parts:
            info, rows = read_index(part)
            theirs = read_head(part, info)
            if theirs != self.head and not ipc.read_schema(ipc.read_message(theirs)).equals(mine, check_metadata=True):
                raise ValueError(f"{part}: another schema")
            found.extend((part, row) for row in rows if not row["retired"])
        return self.commit((row, _blocks(part, row)) for part, row in found)

    def discard_unpublished(self, count: int) -> None:
        """Cut the tail a caller wrote before its catalog transaction rolled back."""
        if not 0 <= count <= self.index.num_rows:
            raise Damaged(f"{self.path}: index is shorter than the catalog")
        if count == self.index.num_rows:
            return
        table = self.index.slice(0, count)
        end = index_end(self.info, table)
        _save_index(self.path, self.info, table, self.durable)
        with self.path.open("r+b") as file:
            file.truncate(end)
            if self.durable:
                _sync(file)
        self.index, self._rows, self.end = table, None, end

    def retire(self, shards) -> None:
        """Out of every read, at once. Their bytes stay until the container is merged."""
        if self._broken is not None:
            raise RuntimeError(f"{self.path}: reopen it, the last commit failed") from self._broken
        gone = {int(shard) for shard in shards}
        missing = gone - set(range(self.index.num_rows))  # a shard's number is its row
        if missing:
            raise ValueError(f"{self.path}: no such shards {sorted(missing)}")
        hit = pc.is_in(self.index["shard"], pa.array(sorted(gone), pa.uint32()))
        table = self.index.set_column(self.index.schema.get_field_index("retired"), "retired",
                                      pc.or_(self.index["retired"], hit))
        try:
            _save_index(self.path, self.info, table)
        except BaseException as error:
            self._broken = error
            raise
        self.index, self._rows = table, None


def rebuild_index(path, app: dict | None = None, *, cut_tail: bool = False) -> int:
    """After the index was lost, and only when someone asks: every whole shard of the file.
    It cannot see damage Arrow decodes without complaint, nor what had been retired. Bytes it
    cannot read stop it, unless `cut_tail`: the next writer would cut them off."""
    path, rows, pending = Path(path), [], None
    with pa.OSFile(str(path)) as file:
        size = file.size()
        ipc.read_message(file)
        head_length = file.tell()
        head = _pread(path, 0, head_length)
        while file.tell() < size:
            at = file.tell()
            try:
                ipc.read_message(file)
                data = _pread(path, at, file.tell() - at)
                batch, meta = ipc.open_stream(head + data, options=_read_options()).read_next_batch_with_custom_metadata()
                batch.validate()
                if meta is not None and meta.get(SHARD) is not None:
                    attrs = json.loads(meta[SHARD])
                    left = attrs.pop("n_batches")
                    if attrs["present"] is not None:
                        attrs["present"] = bytes.fromhex(attrs["present"])
                    pending = [attrs, at, left, left]
            except (pa.ArrowException, OSError, EOFError, StopIteration, ValueError, KeyError):
                break
            if pending is None:
                break
            pending[2] -= 1
            if pending[2] == 0:
                attrs, start, _left, count = pending
                rows.append({**attrs, "shard": len(rows), "offset": start, "length": file.tell() - start,
                             "crc": zlib.crc32(_pread(path, start, file.tell() - start)),
                             "n_batches": count, "retired": False})
                pending = None
    end = rows[-1]["offset"] + rows[-1]["length"] if rows else head_length
    if end != size and not cut_tail:
        raise Damaged(f"{path}: {size - end} bytes after the last whole shard; nothing was written")
    _save_index(path, {"format": FORMAT, "head_length": head_length, "head_crc": zlib.crc32(head),
                       "app": app or {}}, rows)
    return len(rows)


def pack_table(table: pa.Table, *, max_chunksize=None) -> bytes:
    """Encode a PyArrow table into an in-memory Arrow IPC stream."""
    buffer = pa.BufferOutputStream()
    with ipc.new_stream(buffer, table.schema) as writer:
        writer.write_table(table, max_chunksize=max_chunksize)
    return buffer.getvalue().to_pybytes()


def unpack_table(data: bytes | bytearray | memoryview) -> pa.Table:
    """Decode an in-memory Arrow IPC stream into a PyArrow table."""
    with ipc.open_stream(data) as reader:
        return reader.read_all()


def read_schema(path, info: dict) -> pa.Schema:
    """Read the Arrow schema recorded in a container header."""
    return ipc.open_stream(read_head(path, info)).schema
