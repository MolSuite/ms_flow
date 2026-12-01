"""Declared relations: cascade, set-null and restrict in one publication; the orphan check."""
import pyarrow as pa
import pytest

from ms_flow.core.database import ProjectStore
from ms_flow.strata import (
    CASCADE, RESTRICT, SET_NULL, DeltaCollection, Relation, Restricted, cascade_delete, declare_relations, orphans,
)


def test_cascade_set_null_restrict_and_orphans(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        sites = DeltaCollection(db, "sites", schema=pa.schema([("id", pa.int64()), ("item_id", pa.int64())]), key=("id",))
        pairs = DeltaCollection(db, "pairs", schema=pa.schema([("id", pa.int64()), ("site_id", pa.int64()), ("blob_id", pa.int64())]), key=("id",))
        notes = DeltaCollection(db, "notes", schema=pa.schema([("blob_id", pa.int64()), ("text", pa.string())]), key=("blob_id",))
        locks = DeltaCollection(db, "locks", schema=pa.schema([("item_id", pa.int64())]), key=("item_id",))
        sites.upsert([{"id": 1, "item_id": 10}, {"id": 2, "item_id": 20}])
        pairs.upsert([{"id": 5, "site_id": 1, "blob_id": 50}, {"id": 6, "site_id": 2, "blob_id": 60}])
        notes.upsert([{"blob_id": 50, "text": "a"}, {"blob_id": 60, "text": "b"}])
        locks.upsert([{"item_id": 20}])
        declare_relations(db, [
            Relation("sites", "item_id", "items", "id", CASCADE),
            Relation("pairs", "site_id", "sites", "id", SET_NULL),
            Relation("notes", "blob_id", "pairs", "blob_id", CASCADE),
            Relation("locks", "item_id", "sites", "item_id", RESTRICT),
        ])
        declare_relations(db, [Relation("sites", "item_id", "items")])  # idempotent

        removed = cascade_delete(db, "items", {"id": [10]})
        assert removed["sites"].to_pylist() == [{"id": 1, "item_id": 10}]
        assert sorted(pairs.read_latest().to_pylist(), key=lambda r: r["id"]) == [{"id": 5, "site_id": None, "blob_id": 50},
                                                   {"id": 6, "site_id": 2, "blob_id": 60}]
        assert orphans(db, {"items": [20]}) == {}
        assert orphans(db, {"items": []}) == {("sites", "item_id"): [20]}

        with pytest.raises(Restricted):  # after the sites cascade: one publication, it rolls back too
            cascade_delete(db, "items", {"id": [20]})
        assert [r["id"] for r in sites.read_latest().to_pylist()] == [2]

        removed = cascade_delete(db, "pairs", {"blob_id": [60]})  # what the app deletes itself
        assert removed["notes"].to_pylist() == [{"blob_id": 60, "text": "b"}]
        assert removed.keys() == {"notes"}
        assert cascade_delete(db, "items", {"id": [20]}, only={"locks"}) == {}  # others untouched
        assert len(sites.read_latest()) == 1
    finally:
        db.disconnect()
