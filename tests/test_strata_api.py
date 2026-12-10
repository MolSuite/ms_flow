import shutil
import subprocess
import sys
import threading
from pathlib import Path

import pyarrow as pa
import pytest
from pydantic import BaseModel

from ms_flow.api import (
    CollectionStore,
    STORAGE_MODES,
    TableSnapshot,
    configure_strata,
    format_entity_id,
    is_entity_id,
    pack_entity_id,
    unpack_entity_id,
)
from ms_flow.core.data import catalog, container
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import Payload


class SampleEntity(BaseModel):
    name: str
    score: float
    blob: bytes | None


def test_collection_append_reports_a_rejected_receipt(tmp_path, monkeypatch):
    with CollectionStore(tmp_path) as store:
        collection = store.create_collection("items", model=SampleEntity)
        batch = pa.Table.from_pylist([{"name": "first", "score": 1, "blob": None}], schema=collection.schema)
        read_index = container.read_index

        def unreadable_part(path, *args, **kwargs):
            if Path(path).name == "part.arrows":
                raise OSError("could not read the staged index")
            return read_index(path, *args, **kwargs)

        monkeypatch.setattr(container, "read_index", unreadable_part)
        with pytest.raises(OSError, match="staged index"):
            collection.append(batch)
        assert collection.count() == 0 and collection.read().num_rows == 0


def test_delta_compaction_serializes_a_new_write(tmp_path, monkeypatch):
    from ms_flow.strata import DeltaCollection

    project = ProjectStore.open_at(tmp_path / "project.db", storage_mode="strata")
    schema = pa.schema([("id", pa.int64())])
    delta = DeltaCollection(project, "items", schema=schema, key=("id",))
    delta.upsert([{"id": 1}])
    snapshot, allow_swap, trying_write, wrote = (threading.Event() for _ in range(4))
    errors = []
    read_latest = delta.read_latest

    def pause_after_snapshot():
        table = read_latest()
        snapshot.set()
        assert allow_swap.wait(10)
        return table

    def run(action):
        try:
            action()
        except BaseException as error:
            errors.append(error)

    def write():
        trying_write.set()
        delta.upsert([{"id": 2}])
        wrote.set()

    monkeypatch.setattr(delta, "read_latest", pause_after_snapshot)
    compactor = threading.Thread(target=run, args=(delta.compact,))
    writer = threading.Thread(target=run, args=(write,))
    compactor.start()
    try:
        assert snapshot.wait(10)
        writer.start()
        assert trying_write.wait(10)
        assert not wrote.wait(0.1)
    finally:
        allow_swap.set()
        compactor.join(10)
        if writer.ident is not None:
            writer.join(10)
        project.disconnect()
    assert not errors
    assert wrote.is_set()
    with CollectionStore(tmp_path) as store:
        reopened = DeltaCollection(store.db, "items", schema=schema, key=("id",))
        assert reopened.read_latest()["id"].to_pylist() == [1, 2]


def test_process_exit_during_publication_hides_the_rows_and_receipt(tmp_path):
    from ms_flow.strata import DeltaCollection

    path = tmp_path / "project.db"
    child = """
import os
import sys
import pyarrow as pa
from ms_flow.core.database import ProjectStore
from ms_flow.strata import DeltaCollection

db = ProjectStore.open_at(sys.argv[1], storage_mode="strata")
delta = DeltaCollection(db, "items", schema=pa.schema([("id", pa.int64())]), key=("id",))

def crash(results):
    delta.upsert(results)
    os._exit(27)

db.publish_results("job", [("chunk", {"id": 1})], crash)
"""
    assert subprocess.run([sys.executable, "-c", child, str(path)]).returncode == 27
    db = ProjectStore.open_at(path)
    try:
        delta = DeltaCollection(db, "items", schema=pa.schema([("id", pa.int64())]), key=("id",))
        assert delta.read_latest().num_rows == 0
        results = [("chunk", {"id": 1})]
        db.publish_results("job", results, delta.upsert)

        def unexpected_replay(_):
            pytest.fail("the committed chunk was replayed")

        db.publish_results("job", results, unexpected_replay)
        assert delta.read_latest()["id"].to_pylist() == [1]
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


@pytest.mark.parametrize("mode", STORAGE_MODES)
def test_collection_store_all_four_storage_modes(tmp_path, mode):
    root = tmp_path / mode.replace("+", "_")
    with CollectionStore(root, mode=mode) as store:
        col = store.create_collection("items", model=SampleEntity, records_per_shard=4, immutable=True)
        batch = pa.table(
            {
                "name": [f"mol_{i}" for i in range(10)],
                "score": [float(i) * -0.5 for i in range(10)],
                "blob": [f"pdb-{i}".encode() if i % 2 == 0 else None for i in range(10)],
            },
            schema=col.schema,
        )
        assert col.append(batch) == 10
        assert col.count() == 10
        out = col.read()
        assert out.to_pydict() == batch.to_pydict()
        sub = col.read(columns=["name", "score"])
        assert sub.column_names == ["name", "score"]
        assert sub["name"].to_pylist() == batch["name"].to_pylist()

        # Verify sqlite+volumes actually stored blobs in PayloadStore .vol files
        if mode == "sqlite+volumes":
            assert any((root / "volumes").glob("*.vol"))
        # Verify strata stored relative paths under data/items/v1/...
        if mode == "strata":
            with store.db.engine.connect() as conn:
                raw_paths = [r[0] for r in conn.exec_driver_sql("SELECT path FROM ms_containers WHERE NOT role LIKE 'payload:%'").all()]
            assert raw_paths and all(not Path(p).is_absolute() and p.startswith("data/items/v1/") for p in raw_paths)


def test_table_snapshot_publish_read_replace_and_clear(tmp_path):
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        configure_strata(db, collections={"snapshots": "analysis/snapshots"})
        snap = TableSnapshot(db, role="snapshots", meta_key="test_snapshot")
        assert snap.read() is None

        t1 = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "label": ["a", "b", "c"]})
        d1 = snap.publish(t1, meta={"version": 1})
        assert d1["n_rows"] == 3 and d1["version"] == 1
        assert snap.read().to_pydict() == t1.to_pydict()

        t2 = pa.table({"id": pa.array([10, 20], pa.int64()), "label": ["x", "y"]})
        snap.publish(t2, meta={"version": 2})
        assert snap.read(columns=["label"]).to_pydict() == {"label": ["x", "y"]}

        assert snap.clear() >= 1
        assert snap.read() is None
    finally:
        db.disconnect()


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
        snap = TableSnapshot(db, role="source", meta_key="test_rel")
        t = pa.table({"x": pa.array([1, 2, 3], pa.int64())})
        snap.publish(t)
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
        files = list(catalog.files(db2, catalog.shard_spec(role="source", generation_id=None)))
        assert len(files) == 1 and Path(files[0]["path"]).is_file()
        assert TableSnapshot(db2, role="source", meta_key="test_rel").read().to_pydict() == t.to_pydict()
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


def test_delta_collection_upsert_delete_compact_and_storage_mode_reopen(tmp_path):
    from ms_flow.core.database.project import ProjectStore
    from ms_flow.strata import DeltaCollection

    db_path = tmp_path / "delta_proj" / "project.db"
    db = ProjectStore.open_at(db_path, storage_mode="strata")
    try:
        schema = pa.schema([
            ("receptor_id", pa.uint64()),
            ("site_name", pa.string()),
            ("cx", pa.float64()),
        ])
        dc = DeltaCollection(db, "binding_sites", schema=schema, key=("receptor_id", "site_name"), records_per_shard=2)
        assert dc.upsert([
            {"receptor_id": 100, "site_name": "p1", "cx": 1.0},
            {"receptor_id": 100, "site_name": "p2", "cx": 2.0},
            {"receptor_id": 200, "site_name": "p1", "cx": 3.0},
        ]) == 3
        # Update p1 on receptor 100 and delete p2
        dc.upsert([{"receptor_id": 100, "site_name": "p1", "cx": 9.5}])
        dc.delete([(100, "p2")])
        latest = dc.read_latest()
        assert latest.num_rows == 2
        rows = {(r["receptor_id"], r["site_name"]): r["cx"] for r in latest.to_pylist()}
        assert rows == {(100, "p1"): 9.5, (200, "p1"): 3.0}
        # Filter query
        only_100 = dc.read_latest(filters={"receptor_id": 100})
        assert only_100.to_pylist() == [{"receptor_id": 100, "site_name": "p1", "cx": 9.5}]
        # Compact into clean version
        assert dc.compact() == 2
        assert {(r["receptor_id"], r["site_name"]): r["cx"] for r in dc.read_latest().to_pylist()} == {
            (100, "p1"): 9.5, (200, "p1"): 3.0
        }
    finally:
        db.disconnect()

    # Reopening WITHOUT passing storage_mode must preserve storage_mode="strata" (no ms_volumes created)
    db2 = ProjectStore.open_at(db_path)
    try:
        with db2.engine.connect() as conn:
            tables = {r[0] for r in conn.exec_driver_sql("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "ms_volumes" not in tables
    finally:
        db2.disconnect()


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


def test_delta_read_latest_cache_pruning_and_unpublished_tail(tmp_path, monkeypatch):
    """Warm, incremental, pruned and in-publication reads all equal a brute-force latest-wins."""
    import random

    from ms_flow.core.data import overlays
    from ms_flow.strata import DeltaCollection

    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        schema = pa.schema([("id", pa.int64()), ("v", pa.string())])
        dc = DeltaCollection(db, "things", schema=schema, key=("id",), records_per_shard=4)
        truth: dict[int, str] = {}
        rng = random.Random(7)

        def check():
            want = sorted(truth.items())
            assert sorted((r["id"], r["v"]) for r in dc.read_latest().to_pylist()) == want
            probe = rng.sample(range(60), 5)
            got = sorted((r["id"], r["v"]) for r in dc.read_latest(filters={"id": probe}).to_pylist())
            assert got == [(k, truth[k]) for k in sorted(probe) if k in truth]

        for step in range(25):
            ids = rng.sample(range(60), 6)
            if step % 4 == 3:
                dc.delete([(i,) for i in ids])
                for i in ids:
                    truth.pop(i, None)
            else:
                dc.upsert([{"id": i, "v": f"{step}-{i}"} for i in ids])
                truth.update({i: f"{step}-{i}" for i in ids})
            if step % 3 == 0:
                overlays._LIVE.clear()  # cold: key lookups take the pruned path
            check()

        # A key lookup on a cold cache opens only the shards whose range holds the key.
        overlays._LIVE.clear()
        opened = []
        real = container.read_table
        monkeypatch.setattr(container, "read_table", lambda p, i, rows, *a, **k: opened.append(len(rows)) or real(p, i, rows, *a, **k))
        key = next(iter(truth))
        assert dc.read_latest(filters={"id": key})["v"].to_pylist() == [truth[key]]
        total = sum(c[2] for c in dc._containers(catalog.active_version_id(db, "things")))
        assert 0 < sum(opened) < total

        # A warm read opens nothing.
        dc.read_latest()
        opened.clear()
        dc.read_latest()
        assert dc.read_latest(filters={"id": key})["v"].to_pylist() == [truth[key]]
        assert opened == []

        # Rolled back: neither the cache nor a later read sees it.
        try:
            with db.publish():
                dc.upsert([{"id": 999, "v": "ghost"}])
                assert 999 in dc.read_latest()["id"].to_pylist()
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        assert 999 not in dc.read_latest()["id"].to_pylist()
        check()
    finally:
        db.disconnect()


class KeyedEntity(BaseModel):
    id: int
    name: str | None
    score: float | None
    blob: bytes | None


@pytest.mark.parametrize("mode", STORAGE_MODES)
def test_collection_table_protocol_is_the_same_in_every_mode(tmp_path, mode):
    """F5: scan / query answer alike whether SQLite runs the predicate (to_sql) or Arrow does."""
    from ms_flow.core.data.idset import IdSet
    from ms_flow.table import col

    with CollectionStore(tmp_path / mode.replace("+", "_"), mode=mode) as store:
        items = store.create_collection("items", model=KeyedEntity, key=("id",), records_per_shard=3)
        items.append(pa.table({
            "id": list(range(10)),
            "name": [None if i == 4 else f"mol_{i}" for i in range(10)],
            "score": [None if i in (2, 7) else (i % 4) * -1.5 for i in range(10)],
            "blob": [f"pdb-{i}".encode() if i % 2 == 0 else None for i in range(10)],
        }, schema=items.schema))
        where = (col("score") < -1) | col("name").contains("MOL_9")
        found = pa.concat_tables(list(items.scan(["id", "blob"], where=where)))
        assert sorted(found["id"].to_pylist()) == [1, 3, 5, 6, 9]
        assert dict(zip(found["id"].to_pylist(), found["blob"].to_pylist()))[6] == b"pdb-6"
        ids = IdSet.from_ids([1, 2, 3, 9])
        assert sorted(pa.concat_tables(list(items.scan(["id"], where=where, ids=ids)))["id"].to_pylist()) == [1, 3, 9]
        page = items.query(["id"], order=[("score", "ascending"), ("id", "ascending")], limit=4, offset=1)
        assert page["id"].to_pylist() == [7, 3, 6, 1]  # nulls (2, 7) first ascending
        page = items.query(["id", "name"], where=col("score").is_valid(), order=[("score", "descending")],
                           limit=3)
        assert page["id"].to_pylist() == [0, 4, 8]
        assert page["name"].to_pylist() == ["mol_0", None, "mol_8"]
        assert items.query(["id"], ids=ids, order=[("id", "descending")], limit=2)["id"].to_pylist() == [9, 3]
        assert items.query(["id"], where=col("id") > 100).num_rows == 0
