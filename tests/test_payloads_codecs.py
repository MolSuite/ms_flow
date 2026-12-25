"""Codecs of payloads: each needle says its own, compression happens in the worker (V5); the size limits."""
import os
import pickle
import random
import sqlite3
import sys
from contextlib import closing

import pytest

from ms_flow.core.database.project import ProjectStore
from ms_flow.payloads import Payload


def specimen(n: int) -> bytes:
    """A text record: the shape repeats, the numbers do not."""
    rng = random.Random(n)
    rows = "".join(f"{rng.uniform(-9, 9):10.4f}{rng.uniform(-9, 9):10.4f}{rng.uniform(-9, 9):10.4f} "
                   f"{rng.choice('AABCDE')}   0  0  0  0  0  0  0  0  0  0  0  0\n" for _ in range(rng.randint(15, 40)))
    return (f"REC{n:07d}\n     header          v1\n\n" + rows + "END\n> <score>\n"
            f"{rng.uniform(-12, -3):.2f}\n\n----\n").encode()


@pytest.fixture
def project(tmp_path):
    store = ProjectStore.open_at(tmp_path / "project.db")
    yield store
    store.dispose()


def put(project, items):
    with project.get_session() as session:
        ids = project.payloads.put(session, items)
        session.commit()
    return ids


def test_every_codec_reads_back_and_a_volume_mixes_them(project):
    data = [specimen(n) for n in range(4)]
    ids = put(project, [Payload(data[0], codec="none"), Payload(data[1], codec="zlib"), Payload(data[2], codec="zstd"),
                        Payload(data[3])])
    assert project.payloads.get_many(ids) == dict(zip(ids, data))
    with closing(sqlite3.connect(project.db_path)) as conn:
        rows = conn.execute("SELECT volume_id, codec, length, raw_length FROM ms_payloads ORDER BY id").fetchall()
    assert [r[1] for r in rows] == [0, 1, 2, 2] and len({r[0] for r in rows}) == 1  # zstd is the default
    assert rows[0][2] == rows[0][3] and all(length < raw for _, _, length, raw in rows[1:])
    with pytest.raises(ValueError, match="unknown codec"):
        put(project, [Payload(b"x", codec="lzma")])


def test_pickling_compresses_so_the_worker_does_it_and_the_writer_only_appends(project, monkeypatch):
    item = Payload(specimen(1) * 20, kind="csv", series="guests")
    blob = pickle.dumps(item)
    assert len(blob) < len(item.data) / 4  # what crosses the process is compressed
    arrived = pickle.loads(blob)
    assert arrived.raw_length == len(item.data) and arrived.packed() is arrived

    from ms_flow import payloads
    monkeypatch.setattr(payloads, "_compress", lambda *a: pytest.fail("the writer compressed again"))
    (pid,) = put(project, [arrived])
    assert project.payloads.get(pid) == item.data


def _zstandard_fails(monkeypatch, error):
    """`import zstandard` raises `error`, as where the package is missing or cannot load."""
    import builtins
    import threading

    from ms_flow import payloads

    real_import = builtins.__import__

    def failing_import(name, *args, **kwargs):
        if name == "zstandard":
            raise error
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(sys.modules, "zstandard", raising=False)
    monkeypatch.setattr(builtins, "__import__", failing_import)
    monkeypatch.setattr(payloads, "_codecs", threading.local())  # no (de)compressor made before


def test_a_missing_zstandard_says_what_to_install(project, monkeypatch):
    (pid,) = put(project, [Payload(specimen(1))])
    _zstandard_fails(monkeypatch, ModuleNotFoundError("No module named 'zstandard'", name="zstandard"))
    reader = ProjectStore.open_at(project.db_path)
    try:
        with pytest.raises(RuntimeError, match="pip install zstandard$"):
            reader.payloads.get(pid)
    finally:
        reader.dispose()


def test_a_zstandard_that_cannot_load_says_why(project, monkeypatch):
    """Installed but not loadable: the reason is in the message, not "pip install zstandard"."""
    (pid,) = put(project, [Payload(specimen(1))])
    mismatch = ImportError("zstd C API versions mismatch; Python bindings were not compiled/linked against "
                           "expected zstd version (10408 returned by the lib, 10507 hardcoded in zstd headers, "
                           "10506 hardcoded in the cext)")
    _zstandard_fails(monkeypatch, mismatch)
    reader = ProjectStore.open_at(project.db_path)
    try:
        with pytest.raises(RuntimeError, match="cannot load: zstd C API versions mismatch") as caught:
            reader.payloads.get(pid)
    finally:
        reader.dispose()
    assert "another package loaded a different libzstd first" in str(caught.value)
    assert "--force-reinstall --no-deps zstandard" in str(caught.value)
    assert caught.value.__cause__ is mismatch
    with pytest.raises(RuntimeError, match="cannot load: undefined symbol") as caught:
        _zstandard_fails(monkeypatch, ImportError("undefined symbol: ZSTD_foo"))
        from ms_flow.payloads import _compress
        _compress("zstd", b"x")
    assert "libzstd" not in str(caught.value)


def test_a_payload_longer_than_the_needle_header_counts_reads_back(project):
    """The needle header keeps 32-bit lengths; the row keeps the whole one (over 4 GiB raw)."""
    big = Payload(b"abc", codec="none", raw_length=(1 << 32) + 3)  # as if 4 GiB came compressed
    (pid,) = put(project, [big])
    assert project.payloads.get(pid) == b"abc"


def test_a_read_cut_short_by_the_kernel_is_finished(project, monkeypatch):
    """One pread returns at most about 2 GiB on Linux: the read loops until it has the needle."""
    import os

    from ms_flow import payloads

    data = random.Random(1).randbytes(1000)
    (pid,) = put(project, [Payload(data, codec="none")])
    real = os.pread
    monkeypatch.setattr(payloads.os, "pread", lambda fd, n, offset: real(fd, min(n, 7), offset))
    assert ProjectStore.open_at(project.db_path).payloads.get(pid) == data


def test_back_to_back_needles_come_in_one_read_and_a_damaged_one_is_still_named(project, monkeypatch):
    from ms_flow import payloads
    data = [specimen(n) for n in range(50)]
    ids = put(project, [Payload(d) for d in data])
    reads = []
    real = os.pread
    monkeypatch.setattr(payloads.os, "pread", lambda fd, n, at: reads.append(n) or real(fd, n, at))
    assert project.payloads.get_many(ids) == dict(zip(ids, data)) and len(reads) == 1

    with closing(sqlite3.connect(project.db_path)) as conn:
        volume_id, offset = conn.execute('SELECT volume_id, "offset" FROM ms_payloads WHERE id = ?', (ids[25],)).fetchone()
    with open(project.payloads.path(volume_id), "r+b") as f:
        f.seek(offset + payloads.NEEDLE)
        f.write(b"\xff")
    with pytest.raises(payloads.PayloadCorrupt, match="checksum"):
        project.payloads.get_many(ids)
    assert project.payloads.get_many(ids[:25] + ids[26:]) == dict(zip(ids[:25] + ids[26:], data[:25] + data[26:]))
