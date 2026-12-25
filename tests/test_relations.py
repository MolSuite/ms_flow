"""Declared relations: cascade, set-null and restrict in one publication; the orphan check."""
import pyarrow as pa
import pytest

from ms_flow.core.database import ProjectStore
from ms_flow.strata import (
    CASCADE, RESTRICT, SET_NULL, Relation, Restricted, Table, cascade_delete, declare_relations, orphans,
)


def test_cascade_set_null_restrict_and_orphans(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        ints = lambda *names: {"rows": pa.schema([(n, pa.int64()) for n in names])}  # noqa: E731
        sites = Table(db, "sites", ints("item_id"))
        pairs = Table(db, "pairs", ints("site_id", "blob_id"), folder="dock/pairs")
        notes = Table(db, "notes", {"rows": pa.schema([("blob_id", pa.int64()), ("text", pa.string())])}, key=("blob_id",))
        locks = Table(db, "locks", ints("item_id"), key=("item_id",))
        sites.upsert(pa.table({"id": [1, 2], "item_id": [10, 20]}))
        pairs.upsert(pa.table({"id": [5, 6], "site_id": [1, 2], "blob_id": [50, 60]}))
        notes.upsert(pa.table({"blob_id": [50, 60], "text": ["a", "b"]}))
        locks.upsert(pa.table({"item_id": [20]}))
        declare_relations(db, [
            Relation("sites", "item_id", "items", "id", CASCADE),
            Relation("pairs", "site_id", "sites", "id", SET_NULL),
            Relation("notes", "blob_id", "pairs", "blob_id", CASCADE),
            Relation("locks", "item_id", "sites", "item_id", RESTRICT),
        ])
        declare_relations(db, [Relation("sites", "item_id", "items")])  # idempotent

        removed = cascade_delete(db, "items", {"id": [10]})
        assert removed["sites"].to_pylist() == [{"id": 1, "item_id": 10}]
        assert pairs.read().to_pylist() == [{"id": 5, "site_id": None, "blob_id": 50},
                                                   {"id": 6, "site_id": 2, "blob_id": 60}]
        assert orphans(db, {"items": [20]}) == {}
        assert orphans(db, {"items": []}) == {("sites", "item_id"): [20]}

        with pytest.raises(Restricted):  # after the sites cascade: one publication, it rolls back too
            cascade_delete(db, "items", {"id": [20]})
        assert [r["id"] for r in sites.read().to_pylist()] == [2]

        removed = cascade_delete(db, "pairs", {"blob_id": [60]})  # what the app deletes itself
        assert removed["notes"].select(["blob_id", "text"]).to_pylist() == [{"blob_id": 60, "text": "b"}]
        assert removed.keys() == {"notes"}
        assert cascade_delete(db, "items", {"id": [20]}, only={"locks"}) == {}  # others untouched
        assert len(sites.read()) == 1
    finally:
        db.disconnect()
