import shutil
import subprocess
import sys
import threading
from pathlib import Path

import pyarrow as pa
import pytest

from ms_flow.api import (
    STORAGE_MODES,
    Table,
    configure_strata,
    format_entity_id,
    is_entity_id,
    pack_entity_id,
    unpack_entity_id,
)
from ms_flow.core.data import catalog, container
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import Payload


def test_repack_serializes_a_concurrent_write(tmp_path, monkeypatch):
    project = ProjectStore.open_at(tmp_path / "project.db", storage_mode="strata")
    groups = {"main": pa.schema([("v", pa.string())])}
    table = Table.declare(project, "items", groups)
    table.upsert(pa.table({"id": [1], "v": ["first"]}))
    table.upsert(pa.table({"id": [1], "v": ["second"]}))
    reading, resume, trying_write, wrote = (threading.Event() for _ in range(4))
    errors = []
    dead_rows = table.store._dead_rows

    def pause(*args):
        result = dead_rows(*args)
        reading.set()
        assert resume.wait(10)
        return result

    def run(action):
        try:
            action()
        except BaseException as error:
            errors.append(error)

    def write():
        trying_write.set()
        table.upsert(pa.table({"id": [2], "v": ["third"]}))
        wrote.set()

    monkeypatch.setattr(table.store, "_dead_rows", pause)
    compactor = threading.Thread(target=run, args=(table.repack,))
    writer = threading.Thread(target=run, args=(write,))
    compactor.start()
    try:
        assert reading.wait(10)
        writer.start()
        assert trying_write.wait(10)
        assert not wrote.wait(0.1)
    finally:
        resume.set()
        compactor.join(10)
        if writer.ident is not None:
            writer.join(10)
    try:
        assert not errors and wrote.is_set()
        assert Table.declare(project, "items", groups).read()["v"].to_pylist() == ["second", "third"]
    finally:
        project.disconnect()


def test_process_exit_during_publication_hides_the_rows_and_receipt(tmp_path):
    path = tmp_path / "project.db"
    child = """
import os
import sys
import pyarrow as pa
from ms_flow.core.database import ProjectStore
from ms_flow.strata import Table

db = ProjectStore.open_at(sys.argv[1], storage_mode="strata")
table = Table.declare(db, "items", {"main": [pa.field("v", pa.string())]})

def crash(results):
    table.upsert(pa.Table.from_pylist(results))
    os._exit(27)

db.publish_results("job", [("chunk", {"id": 1, "v": "new"})], crash)
"""
    assert subprocess.run([sys.executable, "-c", child, str(path)]).returncode == 27
    db = ProjectStore.open_at(path)
    try:
        table = Table.declare(db, "items", {"main": [pa.field("v", pa.string())]})
        assert table.count() == 0
        results = [("chunk", {"id": 1, "v": "new"})]
        db.publish_results("job", results, lambda rows: table.upsert(pa.Table.from_pylist(rows)))

        def unexpected_replay(_):
            pytest.fail("the committed chunk was replayed")

        db.publish_results("job", results, unexpected_replay)
        assert table.read()["id"].to_pylist() == [1]
    finally:
        db.disconnect()


def test_physical_entity_id_roundtrip_and_bounds():
    eid = pack_entity_id(1, 0, 0)
    assert is_entity_id(eid)
    assert eid >= (1 << 32)
    assert not is_entity_id(1)
    assert not is_entity_id(0)
    assert not is_entity_id(True)
    assert unpack_entity_id(eid) == (1, 0, 0)
    assert format_entity_id(eid) == "c1:s0:r0"

    eid2 = pack_entity_id(42, 315, 255)
    assert unpack_entity_id(eid2) == (42, 315, 255)
    assert format_entity_id(eid2) == "c42:s315:r255"

    with pytest.raises(ValueError):
        pack_entity_id(0, 0, 0)
    with pytest.raises(ValueError):
        pack_entity_id(1, 70000, 0)
    with pytest.raises(ValueError):
        pack_entity_id(1, 0, 70000)
    with pytest.raises(ValueError):
        unpack_entity_id(123)


def test_project_relative_paths_survive_directory_move(tmp_path):
    orig = tmp_path / "proj_a"
    moved = tmp_path / "proj_b"
    db = ProjectStore.open_at(orig / "project.db")
    try:
        configure_strata(
            db,
            collections={"source": "ligands"},
            payloads={"default": ("receptors", 16, 1 << 20)},
            directory="data",
        )
        snap = Table.snapshots(db, role_prefix="source", key_prefix="test:")
        t = pa.table({"x": pa.array([1, 2, 3], pa.int64())})
        snap.publish("rel", t)
        with db.get_session() as session:
            (pid,) = db.payloads.put(session, [Payload(b"portable-receptor", "pdb")])
            session.commit()
        with db.engine.connect() as conn:
            cat_paths = [r[0] for r in conn.exec_driver_sql("SELECT path FROM ms_containers WHERE NOT role LIKE 'payload:%'").all()]
            pay_paths = [r[0] for r in conn.exec_driver_sql("SELECT path FROM ms_containers WHERE role LIKE 'payload:%'").all()]
        assert all(not Path(p).is_absolute() for p in cat_paths + pay_paths)
    finally:
        db.disconnect()

    shutil.move(str(orig), str(moved))
    db2 = ProjectStore.open_at(moved / "project.db")
    try:
        assert db2.payloads.get(pid) == b"portable-receptor"
        assert Table.snapshots(db2, role_prefix="source", key_prefix="test:").read("rel").equals(t)
    finally:
        db2.disconnect()


def test_merge_skips_immutable_containers(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "MAX_SHARDS", 1)
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure_strata(db, collections={"source": "ligands"})
        gen = catalog.create_generation(db, step="import")
        catalog.activate_generation(db, gen)
        folder = tmp_path / "parts"
        folder.mkdir()
        parts = []
        for i in range(2):
            p = folder / f"p{i}.arrows"
            tbl = pa.table({"v": pa.array([i], pa.int64())})
            app = container.Appender.create(p, tbl.schema, {"immutable": True}, durable=False)
            app.commit([container.encode(tbl.schema, tbl.to_batches(), dict(base_id=i, slot_count=1, n_records=1, part=f"p{i}"))])
            parts.append(catalog.file_row(p, role="source", generation_id=gen, part=f"p{i}"))
        with catalog.ContainerWriter(db, folder, generation_id=gen, role="source") as w:
            w.commit_parts(parts)
        monkeypatch.setattr(catalog, "MAX_SHARDS", 10)
        assert len(list(catalog.files(db))) == 2
        assert catalog.merge(db, gen, "source") == 0
        assert len(list(catalog.files(db))) == 2
    finally:
        db.disconnect()


def test_unified_catalog_tables_and_per_collection_versioning(tmp_path):
    """Unified catalog has no auxiliary strata tables and versions collections independently."""
    from ms_flow import strata
    from ms_flow.payloads import Payload

    db = ProjectStore.open_at(tmp_path / "project.db", storage_mode="strata")
    try:
        strata.configure_project(
            db,
            collections={"source": "ligands", "prepared:ad4": "ligands/prepared/ad4"},
            payloads={"default": ("assets", 8, 1 << 20)},
            directory="data",
        )
        with db.get_session() as session:
            pids = db.payloads.put(session, [Payload(b"abc", kind="mol", series="default")])
            session.commit()
        assert db.payloads.get(pids[0]) == b"abc"

        with db.engine.connect() as conn:
            tables = {
                r[0]
                for r in conn.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).all()
            }
            for gone in (
                "ms_shard_files",
                "ms_shard_generations",
                "ms_strata_payload_containers",
                "ms_strata_pending_containers",
                "ms_strata_container_sequence",
                "ms_collection_schemas",
                "ms_artifact_capabilities",
                "ms_operation_runs",
                "project_artifacts",
                "project_operation_runs",
            ):
                assert gone not in tables
            assert {"ms_collections", "ms_collection_versions", "ms_containers", "ms_artifacts"}.issubset(tables)
            if "ms_volumes" in tables:
                assert conn.exec_driver_sql("SELECT count(*) FROM ms_volumes").scalar() == 0

        # Independent versioning for 'source' vs 'prepared:ad4'
        src_v1 = catalog.create_version(db, collection="source", step="import")
        catalog.activate_version(db, src_v1)
        ad4_v1 = catalog.create_version(db, collection="prepared:ad4", step="prep-v1")
        catalog.activate_version(db, ad4_v1)
        ad4_v2 = catalog.create_version(db, collection="prepared:ad4", step="prep-v2")
        catalog.activate_version(db, ad4_v2)

        assert catalog.active_version_id(db, "source") == src_v1
        assert catalog.active_version_id(db, "prepared:ad4") == ad4_v2
        cols = {c["name"]: c for c in catalog.list_collections(db)}
        assert "source" in cols and "prepared:ad4" in cols and "payload:default" in cols
    finally:
        db.dispose()


def test_role_overrides_container_mask_pruning_and_entity_sets(tmp_path):
    from ms_flow.core.data import catalog, container
    from ms_flow.core.database.project import ProjectStore
    from ms_flow.strata import (
        active_role_overrides,
        add_to_entity_set,
        compact_role_overrides,
        delete_entity_set,
        list_entity_sets,
        pack_entity_id,
        read_entity_set,
        remove_from_entity_set,
        set_role_overrides,
        write_entity_set,
    )

    LIGAND, RECEPTOR = 1, 2
    db = ProjectStore.open_at(tmp_path / "proj" / "project.db", storage_mode="strata")
    try:
        gen = catalog.create_version(db, collection="molecules:protein", step="import")
        catalog.activate_version(db, gen)
        p1 = tmp_path / "proj" / "data" / "molecules" / "proteins" / "c1.arrows"
        p1.parent.mkdir(parents=True, exist_ok=True)
        schema = pa.schema([("name", pa.string()), ("role_mask", pa.uint8())])
        app = container.Appender.create(p1, schema, durable=False)
        batch = pa.RecordBatch.from_pydict({"name": ["protA", "protB"], "role_mask": [RECEPTOR, RECEPTOR]}, schema=schema)
        app.commit([container.encode(schema, [batch], dict(base_id=0, slot_count=2, n_records=2))])
        cid = catalog.add_file(db, p1, generation_id=gen, role="molecules:protein", role_mask=RECEPTOR)

        # Before override: visible to RECEPTOR, pruned for LIGAND.
        assert len(list(catalog.files(db, catalog.shard_spec(role="molecules:protein"), role_mask_any=RECEPTOR))) == 1
        assert len(list(catalog.files(db, catalog.shard_spec(role="molecules:protein"), role_mask_any=LIGAND))) == 0

        # Toggle protA to be BOTH receptor and ligand without rewriting the container.
        eid_a = pack_entity_id(cid, 0, 0)
        eid_b = pack_entity_id(cid, 0, 1)
        set_role_overrides(db, {eid_a: LIGAND | RECEPTOR}, reason="ppi")
        set_role_overrides(db, {eid_b: RECEPTOR}, reason="confirm")
        assert active_role_overrides(db) == {eid_a: LIGAND | RECEPTOR, eid_b: RECEPTOR}
        assert len(list(catalog.files(db, catalog.shard_spec(role="molecules:protein"), role_mask_any=LIGAND))) == 1
        assert compact_role_overrides(db) is not None
        assert active_role_overrides(db) == {eid_a: LIGAND | RECEPTOR, eid_b: RECEPTOR}

        # Entity sets as Arrow IPC sidecars
        write_entity_set(db, "hits", [eid_b, eid_a, eid_a])
        assert read_entity_set(db, "hits").tolist() == sorted([eid_a, eid_b])
        eid_c = pack_entity_id(cid, 0, 2)
        add_to_entity_set(db, "hits", [eid_c])
        assert read_entity_set(db, "hits").tolist() == sorted([eid_a, eid_b, eid_c])
        remove_from_entity_set(db, "hits", [eid_b])
        assert read_entity_set(db, "hits").tolist() == sorted([eid_a, eid_c])
        assert list_entity_sets(db) == {"hits": 2}
        assert delete_entity_set(db, "hits") == 1
        assert read_entity_set(db, "hits").size == 0
    finally:
        db.disconnect()


def test_overlay_writes_roll_back_and_after_commit_waits(tmp_path):
    from ms_flow.core.data import catalog, container
    from ms_flow.core.database.project import ProjectStore
    from ms_flow.strata import active_role_overrides, read_entity_set, set_role_overrides, write_entity_set

    db = ProjectStore.open_at(tmp_path / "proj" / "project.db", storage_mode="strata")
    try:
        gen = catalog.create_version(db, collection="things", step="import")
        catalog.activate_version(db, gen)
        path = tmp_path / "proj" / "data" / "things" / "c1.arrows"
        path.parent.mkdir(parents=True, exist_ok=True)
        schema = pa.schema([("name", pa.string())])
        app = container.Appender.create(path, schema, durable=False)
        batch = pa.RecordBatch.from_pydict({"name": ["a"]}, schema=schema)
        app.commit([container.encode(schema, [batch], dict(base_id=0, slot_count=1, n_records=1))])
        cid = catalog.add_file(db, path, generation_id=gen, role="things", role_mask=1)

        # Keys are opaque record ids; the caller names each record's container for the mask.
        set_role_overrides(db, {5: 2}, containers={5: cid})
        assert active_role_overrides(db) == {5: 2}
        assert len(list(catalog.files(db, catalog.shard_spec(role="things"), role_mask_any=2))) == 1

        write_entity_set(db, "hits", [1, 2])
        overlay_dir = tmp_path / "proj" / "data" / "overlays"
        files_before = sorted(overlay_dir.rglob("*"))
        ran = []
        try:
            with db.publish():
                write_entity_set(db, "hits", [3])
                set_role_overrides(db, {6: 4}, containers={6: cid})
                db.after_commit(lambda: ran.append("job"))
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        assert ran == []
        assert read_entity_set(db, "hits").tolist() == [1, 2]
        assert active_role_overrides(db) == {5: 2}
        assert sorted(overlay_dir.rglob("*")) == files_before

        with db.publish():
            write_entity_set(db, "hits", [3])
            db.after_commit(lambda: ran.append("job"))
            assert ran == []
        assert ran == ["job"]
        assert read_entity_set(db, "hits").tolist() == [3]
        db.after_commit(lambda: ran.append("now"))
        assert ran == ["job", "now"]
    finally:
        db.dispose()


@pytest.mark.parametrize("mode", STORAGE_MODES)
def test_declared_table_reads_writes_and_rolls_back_in_every_mode(tmp_path, mode):
    from ms_flow.strata import IdSet, open_table
    from ms_flow.table import col

    path = tmp_path / "project.db"
    db = ProjectStore.open_at(path, storage_mode=mode)
    groups = {
        "data": [
            pa.field("name", pa.string(), nullable=False),
            pa.field("score", pa.float64()),
            pa.field("flag", pa.bool_()),
        ],
        "content": [pa.field("blob", pa.binary())],
    }
    try:
        items = Table.declare(db, "items", groups, key=("name",), mode=mode)
        names = [f"item_{i}" for i in range(10)]
        assert items.upsert(pa.table({
            "id": list(range(10)),
            "name": names,
            "score": [None if i in (2, 7) else (i % 4) * -1.5 for i in range(10)],
            "flag": [i % 2 == 0 for i in range(10)],
            "blob": [f"data-{i}".encode() if i % 2 == 0 else None for i in range(10)],
        })).tolist() == list(range(10))
        where = (col("score") < -1) | col("name").contains("ITEM_9")
        found = items.scan(["blob", "flag"], where=where).read_all()
        assert found["id"].to_pylist() == [1, 3, 5, 6, 9]
        assert found["blob"].to_pylist()[3] == b"data-6"
        assert found["flag"].to_pylist() == [False, False, False, True, False]
        ids = IdSet.from_ids([1, 2, 3, 9])
        assert items.ids(where, ids=ids).ids().tolist() == [1, 3, 9]
        assert items.count(where, ids=ids) == 3
        order = [("score", "ascending"), ("id", "ascending")]
        assert items.top(order, 5, []).slice(1)["id"].to_pylist() == [7, 3, 6, 1]
        assert items.top([("id", "descending")], 2, [], ids=ids)["id"].to_pylist() == [9, 3]

        assert items.upsert(pa.table({"name": ["item_6"], "blob": [b"replacement"]})).tolist() == [6]
        assert items.upsert(pa.table({"id": [6], "flag": [False]})).tolist() == [6]
        assert items.read(["blob"], where=col("blob") == b"replacement")["id"].to_pylist() == [6]
        with pytest.raises(RuntimeError, match="abort"):
            with db.publish():
                items.upsert(pa.table({"id": [6], "blob": [b"rolled back"]}))
                raise RuntimeError("abort")
        assert items.read(["blob", "flag"], ids=IdSet.from_ids([6])).to_pylist() == [
            {"id": 6, "blob": b"replacement", "flag": False}
        ]
        if mode == "sqlite+volumes":
            assert list(tmp_path.rglob("*.vol"))
            with db.engine.connect() as conn:
                payload_id = conn.exec_driver_sql("SELECT blob FROM table_items WHERE id=6").scalar_one()
            assert db.payloads.get(payload_id) == b"replacement"
            assert payload_id not in db.payloads.check().unreferenced
        assert items.delete(col("name") == "item_6") == 1
    finally:
        db.disconnect()

    reopened = ProjectStore.open_at(path)
    try:
        items = open_table(reopened, "items")
        assert items is not None and items.count() == 9
        assert items.read(["blob"], ids=IdSet.from_ids([0]))["blob"].to_pylist() == [b"data-0"]
    finally:
        reopened.disconnect()
