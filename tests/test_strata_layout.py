from pathlib import Path

import pyarrow as pa
import pytest

from ms_flow.core.data import catalog, container
from ms_flow.core.data.shard import write_table
from ms_flow.core.database import ProjectStore
from ms_flow.strata_layout import configure, for_project


@pytest.fixture
def project(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    configure(db, {"source": "entries", "summary": "results/summary", "payload": "results/payload",
                   "models": "entities/models"})
    try:
        yield db
    finally:
        db.disconnect()


def receipt(tmp_path, token, *, role="source", generation=None):
    part = tmp_path / "parts" / f"{role}-{token}.arrows"
    write_table(part, pa.table({"item": [token]}), part=token)
    return catalog.file_row(part, role=role, generation_id=generation, part=token)


@pytest.mark.parametrize("interrupted", [False, True])
def test_bucket_rotation_replay_and_merge(project, tmp_path, monkeypatch, interrupted):
    from ms_flow import strata_layout

    monkeypatch.setattr(strata_layout, "_BUCKET_SIZE", 2)
    monkeypatch.setattr(catalog, "MAX_SHARDS", 1)
    generation = catalog.create_generation(project, step="input")
    catalog.activate_generation(project, generation)
    parts = [receipt(tmp_path, str(i), generation=generation) for i in range(3)]
    with catalog.ContainerWriter(project, tmp_path / "parts", generation_id=generation) as writer:
        accepted = writer.commit_parts(parts)
        assert all(item.get("shards") for item in accepted)
    files = [Path(row["path"]).relative_to(tmp_path).as_posix() for row in catalog.files(project)]
    assert files == [f"data/entries/v1/{bucket}/c{num:06d}.arrows" for bucket, num in
                     [("0000", 1), ("0000", 2), ("0001", 3)]]
    with catalog.ContainerWriter(project, tmp_path / "other-parts", generation_id=generation) as writer:
        assert writer.commit_parts(parts) == accepted
    monkeypatch.setattr(catalog, "MAX_SHARDS", 10)
    if interrupted:
        def stop(step):
            if step == "merge:swapped":
                raise RuntimeError("after catalog swap")

        monkeypatch.setattr(catalog, "_step", stop)
        with pytest.raises(RuntimeError, match="after catalog swap"):
            catalog.merge(project, generation, "source")
        assert all((tmp_path / name).exists() for name in files)
        with catalog.ContainerWriter(project, tmp_path / "other-parts", generation_id=generation) as writer:
            assert all(item.get("shards") for item in writer.commit_parts(parts))
    else:
        assert catalog.merge(project, generation, "source") == 3
    (merged,) = catalog.files(project)
    path = Path(merged["path"])
    assert path.relative_to(tmp_path).as_posix() == "data/entries/v1/0001/c000004.arrows"
    info, rows = container.read_index(path)
    assert container.read_table(path, info, rows)["item"].to_pylist() == ["0", "1", "2"]
    assert all(not (tmp_path / name).exists() for name in files)


def test_orphans_are_recovered_and_their_names_stay_taken(project, tmp_path):
    layout = for_project(project)
    orphan = layout.allocate(project, "source", None, ".arrows")
    container.Appender.create(orphan, pa.schema([("item", pa.string())]))
    assert orphan.is_file() and container.index_path(orphan).is_file()
    part = receipt(tmp_path, "next")
    with catalog.ContainerWriter(project, tmp_path / "parts", generation_id=None) as writer:
        writer.commit_parts([part])
    assert not orphan.exists() and not container.index_path(orphan).exists()
    (file,) = catalog.files(project)
    path = Path(file["path"])
    assert path.name == "c000002.arrows"
    # Crash after the catalogue write and before pending-allocation cleanup.
    with project.engine.begin() as conn:
        conn.exec_driver_sql(
            "INSERT INTO ms_containers "
            "(role, path, status, n_shards, n_records, n_active, n_shards_excluded, "
            "n_rows, n_retired, end, raw_bytes, stored_bytes, scopes, location, error, created_at) "
            "VALUES ('source', ?, 'pending', 0, 0, 0, 0, 0, 0, 0, 0, 0, '', '', '', CURRENT_TIMESTAMP)",
            (str(path),),
        )
    with catalog.ContainerWriter(project, tmp_path / "parts", generation_id=None) as writer:
        assert writer.commit_parts([part])[0]["shards"]
    assert path.exists()


def test_paired_results_publish_in_separate_collections(project, tmp_path):
    bulk = receipt(tmp_path, "p", role="payload")
    head = receipt(tmp_path, "s", role="summary")
    item = {"part": "task", "path": head["path"], "bulk": bulk["path"]}
    with catalog.PairWriter(project, tmp_path / "parts", generation_id=None,
                            roles=("payload:run-42", "summary:run-42")) as writer:
        accepted = writer.commit_parts([item])
        assert accepted[0]["shards"]
    for role, directory in [("summary", "summary"), ("payload", "payload")]:
        (file,) = catalog.files(project, catalog.shard_spec(role=f"{role}:run-42"))
        path = Path(file["path"]).relative_to(tmp_path)
        assert path.as_posix() == f"data/results/{directory}/run-42/v1/0000/c000001.arrows"


def test_one_entity_keeps_its_models_across_shards(project, tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "MAX_SHARDS", 1)
    expected = {1: b"first", 2: b"second", 3: b"third"}
    parts = []
    for shard, ids in enumerate(((1, 2), (3,))):
        path = tmp_path / "parts" / f"models-{shard}.arrows"
        part = f"models:{shard}"
        write_table(path, pa.table({"entity_id": [42] * len(ids), "model_id": list(ids),
                                    "structure": [expected[i] for i in ids]}), part=part, base_id=2 * shard)
        parts.append(catalog.file_row(path, part=part, role="models", generation_id=None))
    with catalog.ContainerWriter(project, tmp_path / "parts", role="models", generation_id=None) as writer:
        assert all(item.get("shards") for item in writer.commit_parts(parts))

    rows = list(catalog.shards(project, catalog.shard_spec(role="models")))
    assert [row["n_records"] for row in rows] == [2, 1]
    assert rows[0]["file_id"] != rows[1]["file_id"]
    recovered = {}
    for row in rows:
        info, index = container.read_index(row["path"])
        for model in container.read_table(row["path"], info, index).to_pylist():
            assert model["entity_id"] == 42
            recovered[model["model_id"]] = model["structure"]
    assert recovered == expected
