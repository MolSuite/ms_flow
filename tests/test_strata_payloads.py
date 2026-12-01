from pathlib import Path
import pickle
import subprocess
import sys
import threading

import pyarrow as pa
import pytest

from ms_flow.core.data import container
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import CODEC_ZSTD, Payload, PayloadGroup
from ms_flow.strata_payloads import CODEC, configure, files


def _paths(db):
    with db.engine.connect() as conn:
        return {row.id: Path(db.db_path).parent / row.path for row in files(db.payloads, conn)}


def test_alternating_processes_preserve_committed_payload_bytes(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db", storage_mode="strata")
    try:
        configure(db, {"default": ("assets", 64, 1 << 20)})
        with db.get_session() as session:
            (first,) = db.payloads.put(session, [Payload(b"first")])
            session.commit()
        child = """
import sys
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import Payload
db = ProjectStore.open_at(sys.argv[1])
with db.get_session() as session:
    (payload_id,) = db.payloads.put(session, [Payload(b"other process")])
    session.commit()
print(payload_id)
"""
        second = int(subprocess.check_output([sys.executable, "-c", child, str(db.db_path)], text=True))
        with db.get_session() as session:
            (third,) = db.payloads.put(session, [Payload(b"third")])
            session.commit()
        assert db.payloads.get_many([first, second, third]) == {
            first: b"first", second: b"other process", third: b"third",
        }
        assert len(set(db.payloads.locations((first, second, third)).values())) == 3
    finally:
        db.disconnect()


def test_payloads_direct_mode_groups_rollback_and_locations(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        # Legacy volume payload written before Strata payloads are configured stays readable.
        with db.get_session() as session:
            (legacy,) = db.payloads.put(session, [Payload(b"legacy", "pdb", "models")])
            session.commit()

        configure(db, {"default": ("assets", 64, 1 << 20), "models": ("models", 4, 30)})
        group = PayloadGroup(kind="pdb", series="models")
        group.add(b"model one")
        group.add(b"second")
        with db.get_session() as session:
            ids = db.payloads.put(session, [group, Payload(b"c" * 31, "pdb", "models")])
            session.commit()

        (path,) = _paths(db).values()
        # Group is stored as 1 Arrow row in shard 0, second payload in shard 1 (raw_bytes > 30).
        assert [r["n_records"] for r in container.read_index(path)[1]] == [1, 1]

        # O(1) locations from SQLite (zero disk I/O).
        locs = db.payloads.locations(ids)
        (cid,) = _paths(db).keys()
        assert locs == {ids[0]: (cid, 0), ids[1]: (cid, 0), ids[2]: (cid, 1)}

        # Rollback immediately hides the payload. The next writer cuts the unpublished tail.
        with db.get_session() as session:
            (rolled_back,) = db.payloads.put(session, [Payload(b"unpublished", "pdb", "models")])
            session.rollback()
        assert db.payloads.kinds([rolled_back]) == {}

        # Next commit appends cleanly as shard 2.
        with db.get_session() as session:
            (new_id,) = db.payloads.put(session, [Payload(b"retry", "pdb", "models")])
            session.commit()
        assert len(container.read_index(path)[1]) == 3
        assert db.payloads.get_many([legacy, *ids, new_id]) == {
            legacy: b"legacy",
            ids[0]: b"model one",
            ids[1]: b"second",
            ids[2]: b"c" * 31,
            new_id: b"retry",
        }
        assert db.payloads.check(full=True).ok
    finally:
        db.disconnect()


def test_worker_packed_payload_and_group_never_decompressed_on_write(tmp_path, monkeypatch):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("receptors", 16, 1 << 20)})
        raw_single = b"ATOM      1  N   MET A   1      20.154  29.699   5.276\n" * 400
        packed_single = Payload(raw_single, "pdb").packed()

        group = PayloadGroup(kind="pdb", series="default")
        part_a = b"MODEL 1\n" + b"HETATM 1 C LIG 1.0 2.0 3.0\n" * 100
        part_b = b"MODEL 2\n" + b"HETATM 2 O LIG 4.0 5.0 6.0\n" * 100
        group.add(part_a)
        group.add(part_b)
        worker_group = pickle.loads(pickle.dumps(group))
        worker_single = pickle.loads(pickle.dumps(packed_single))

        def no_decode(*args):
            raise AssertionError("parent decoded a worker-packed payload on write")

        with monkeypatch.context() as guard, db.get_session() as session:
            guard.setattr(db.payloads, "_decode", no_decode)
            ids = db.payloads.put(session, [worker_single, worker_group])
            session.commit()

        (new_path,) = _paths(db).values()
        info, index = container.read_index(new_path)
        assert info["app"]["encoding"] == "direct"
        table = container.read_table(new_path, info, index)
        assert table.num_rows == 2
        assert table["data"][0].as_py() == worker_single.data
        assert table["codec"][0].as_py() == CODEC_ZSTD
        assert table["raw_length"][0].as_py() == len(raw_single)
        assert table["data"][1].as_py() == worker_group.packed()[0].data
        assert db.payloads.get_many(ids) == {ids[0]: raw_single, ids[1]: part_a, ids[2]: part_b}
    finally:
        db.disconnect()


def test_zstd_dictionary_frames_preserved(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("ligands", 64, 1 << 20)})
        samples = [f"ATOM {i:5d} CA ALA A {i%99:3d} 12.345 67.890 11.223\n".encode() * 8 for i in range(120)]
        with db.get_session() as session:
            db.payloads.put(session, [Payload(s, "pdb", "default") for s in samples])
            session.commit()
        dict_file = db.payloads.train_dictionary("default", samples=120, size=16384)
        sample_new = b"ATOM 99999 CA ALA A 42 12.345 67.890 11.223\n" * 8
        packed_with_dict = Payload(sample_new, "pdb", "default", dictionary=str(dict_file)).packed()
        with db.get_session() as session:
            (pid,) = db.payloads.put(session, [packed_with_dict])
            session.commit()
        assert db.payloads.get(pid) == sample_new
        assert db.payloads.check(full=True).ok
    finally:
        db.disconnect()


def test_compaction_true_byte_ratio_partial_group_and_purge(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 4, 1 << 20)})
        group = PayloadGroup(kind="bin", series="default")
        group.add(b"a" * 1000)
        group.add(b"b" * 100)
        with db.get_session() as session:
            ids = db.payloads.put(session, [group, Payload(b"c" * 200)])
            session.commit()
        (old_path,) = _paths(db).values()
        # Release the 1000B part (1000 / 1300 = 76.9% dead bytes, even though 2/3 rows are alive).
        assert db.payloads.release([ids[0]]) == 1
        report = db.payloads.check()
        (cid,) = _paths(db).keys()
        assert report.dead[cid] > 0.7

        stats = db.payloads.compact(min_dead=0.5)
        assert stats["volumes"] == 1 and stats["moved"] == 2
        assert not old_path.exists() and not container.index_path(old_path).exists()
        assert db.payloads.get_many([ids[1], ids[2]]) == {ids[1]: b"b" * 100, ids[2]: b"c" * 200}
        assert db.payloads.check(full=True).dead == {}

        assert db.payloads.release([ids[1], ids[2]]) == 2
        assert not _paths(db)
    finally:
        db.disconnect()


def test_orphan_detection_and_repair(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 4, 1 << 20)})
        with db.engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE app_refs (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES ms_payloads(id))")
        with db.get_session() as session:
            (pid,) = db.payloads.put(session, [Payload(b"live-data")])
            session.connection().exec_driver_sql("INSERT INTO app_refs VALUES (1, ?)", (pid,))
            session.commit()
        orphan = tmp_path / "data/assets/v1/0000/c999999.arrows"
        container.Appender.create(orphan, pa.schema([("data", pa.large_binary())]))
        report = db.payloads.check()
        assert not report.clean
        assert any("c999999.arrows" in p for p in report.strata_orphans)
        after = db.payloads.repair(report)
        assert not orphan.exists() and not container.index_path(orphan).exists()
        assert after.ok and not after.strata_orphans
        assert db.payloads.get(pid) == b"live-data"
    finally:
        db.disconnect()


def test_legacy_v1_container_remains_readable_alongside_v2(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 4, 1 << 20)})
        old_path = tmp_path / "data/assets/v1/0000/c000001.arrows"
        legacy = pa.table(
            {"id": [1], "kind": ["pdb"], "data": [b"old"]},
            schema=pa.schema([("id", pa.int64()), ("kind", pa.string()), ("data", pa.large_binary())]),
        )
        writer = container.Appender.create(old_path, legacy.schema, {"kind": "project_payloads"})
        writer.commit([container.encode(legacy.schema, legacy.to_batches(), dict(base_id=1, slot_count=1, n_records=1))])
        with db.engine.begin() as conn:
            conn.exec_driver_sql(
                "INSERT INTO ms_containers "
                "(id, role, path, status, n_shards, n_records, n_active, n_shards_excluded, "
                "n_rows, n_retired, end, raw_bytes, stored_bytes, scopes, location, error, created_at) "
                "VALUES (1, 'payload:default', ?, 'ready', 1, 0, 0, 0, 0, 0, ?, 0, ?, '', '', '', CURRENT_TIMESTAMP)",
                (old_path.relative_to(tmp_path).as_posix(), writer.end, writer.end),
            )
            conn.exec_driver_sql(
                'INSERT INTO ms_payloads (id,volume_id,kind,codec,"offset",length,raw_length,crc32) '
                "VALUES (1,1,'pdb',?,0,0,0,0)",
                (CODEC,),
            )
        raw = b"new v2 payload" * 100
        with db.get_session() as session:
            (new_id,) = db.payloads.put(session, [Payload(raw, "pdb")])
            session.commit()
        assert db.payloads.get_many([1, new_id]) == {1: b"old", new_id: raw}
    finally:
        db.disconnect()


def test_concurrent_reader_and_writer_without_lock_errors(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 16, 1 << 20)})
        with db.get_session() as session:
            seed_ids = db.payloads.put(session, [Payload(f"seed-{i}".encode() * 100) for i in range(10)])
            session.commit()

        errors = []

        def reader():
            try:
                for _ in range(30):
                    got = db.payloads.get_many(seed_ids)
                    assert len(got) == 10
            except Exception as exc:
                errors.append(exc)

        t = threading.Thread(target=reader)
        t.start()
        for batch in range(10):
            with db.get_session() as session:
                db.payloads.put(session, [Payload(f"w-{batch}-{i}".encode() * 500) for i in range(8)])
                session.commit()
        t.join()
        assert not errors
    finally:
        db.disconnect()
