from pathlib import Path

import pyarrow as pa

from ms_flow.core.data import container
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import Payload, PayloadGroup
from ms_flow.strata_payloads import CODEC, configure, files, migrate


def _paths(db):
    with db.engine.connect() as conn:
        return {row.id: Path(db.db_path).parent / row.path for row in files(db.payloads, conn)}


def test_payloads_keep_catalog_ids_and_recover_unpublished_shards(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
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

        path, = _paths(db).values()
        assert [r["n_records"] for r in container.read_index(path)[1]] == [2, 1]
        with db.get_session() as session:
            (rolled_back,) = db.payloads.put(session, [Payload(b"unpublished", "pdb", "models")])
            session.rollback()
        assert len(container.read_index(path)[1]) == 3

        store = db.payloads
        assert store.kinds([rolled_back]) == {}
        with db.get_session() as session:
            (new_id,) = store.put(session, [Payload(b"retry", "pdb", "models")])
            session.commit()
        assert len(container.read_index(path)[1]) == 3
        assert store.get_many([legacy, *ids, new_id]) == {
            legacy: b"legacy", ids[0]: b"model one", ids[1]: b"second", ids[2]: b"c" * 31, new_id: b"retry",
        }
        assert migrate(db) == 1 and migrate(db) == 0
        assert store.get(legacy) == b"legacy"
        assert store.check(full=True).ok
        assert len(_paths(db)) == 2  # migration keeps older IDs in their own sorted Arrow container
    finally:
        db.disconnect()


def test_compaction_rewrites_only_live_payloads_and_reclaims_empty_containers(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 4, 1 << 20)})
        with db.get_session() as session:
            values = {i: bytes([i]) * 300 for i in range(8)}
            ids = db.payloads.put(session, [Payload(data) for data in values.values()])
            session.commit()
        old, = _paths(db).values()
        assert db.payloads.release(ids[1:7]) == 6
        stats = db.payloads.compact()
        assert stats["volumes"] == 1 and stats["moved"] == 2
        assert not old.exists() and not container.index_path(old).exists()
        assert db.payloads.get_many([ids[0], ids[7]]) == {ids[0]: values[0], ids[7]: values[7]}
        assert db.payloads.check(full=True).dead == {}
        assert db.payloads.release([ids[0], ids[7]]) == 2
        assert not _paths(db)
    finally:
        db.disconnect()


def test_new_containers_preserve_worker_frames_and_keep_old_payload_paths(tmp_path, monkeypatch):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure(db, {"default": ("assets", 4, 1 << 20)})
        old_path = tmp_path / "data/assets/v1/0000/c000001.arrows"
        legacy = pa.table({"id": [1], "kind": ["pdb"], "data": [b"old"]},
                          schema=pa.schema([("id", pa.int64()), ("kind", pa.string()), ("data", pa.large_binary())]))
        writer = container.Appender.create(old_path, legacy.schema, {"kind": "project_payloads"})
        writer.commit([container.encode(legacy.schema, legacy.to_batches(), dict(base_id=1, slot_count=1, n_records=1))])
        with db.engine.begin() as conn:
            conn.exec_driver_sql("INSERT INTO ms_volumes (id,series,state,size) VALUES (1,'default','strata',?)", (writer.end,))
            conn.exec_driver_sql("INSERT INTO ms_strata_payload_containers VALUES (1,?,1,1)",
                                (old_path.relative_to(tmp_path).as_posix(),))
            conn.exec_driver_sql('INSERT INTO ms_payloads (id,volume_id,kind,codec,"offset",length,raw_length,crc32) '
                                "VALUES (1,1,'pdb',?,0,0,0,0)", (CODEC,))
        configure(db, {"default": ("receptors", 4, 1 << 20, "containers")})
        raw = b"model coordinates\n" * 1000
        packed = Payload(raw, "pdb").packed()

        def no_decode(*args):
            raise AssertionError("decoded a worker's packed payload on write")

        with monkeypatch.context() as guard, db.get_session() as session:
            guard.setattr(db.payloads, "_decode", no_decode)
            (new_id,) = db.payloads.put(session, [packed])
            session.commit()
        new_path = tmp_path / "containers/receptors/v1/0000/c000001.arrows"
        assert set(_paths(db).values()) == {old_path, new_path}
        info, index = container.read_index(new_path)
        table = container.read_table(new_path, info, index)
        assert table["data"][0].as_py() == packed.data
        assert table["raw_length"][0].as_py() == len(raw)
        assert db.payloads.get_many([1, new_id]) == {1: b"old", new_id: raw}
    finally:
        db.disconnect()
