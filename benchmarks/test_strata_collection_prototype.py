import pytest
import pyarrow as pa
from pydantic import BaseModel
import sqlalchemy as sa

from ms_flow.collection_schema import Int32, Int64, UInt32, arrow_schema, compile_columns
from ms_flow.core.data import container as ipc

from benchmarks.strata_collection_prototype import CollectionStore


class Entry(BaseModel):
    # Declaration only. The write path must never instantiate an Entry.
    batch: Int32
    local_id: UInt32
    record: bytes
    charge: Int32 | None = None

    def __init__(self, **data):
        raise AssertionError("the model is a schema declaration only")


@pytest.mark.parametrize("mode", ["sqlite", "ipc", "strata"])
def test_same_definition_round_trips(tmp_path, mode):
    rows = [{"batch": 65536, "local_id": i, "record": b"sample", "charge": None if i % 3 else -1}
            for i in range(515)]
    store = CollectionStore(tmp_path, mode)
    collection = store.create_collection("entries", model=Entry, key=("batch", "local_id"), records_per_shard=256)
    schema = collection.schema
    assert schema.names == ["batch", "local_id", "record", "charge"]
    assert schema.types == [pa.int32(), pa.uint32(), pa.binary(), pa.int32()]
    assert [field.nullable for field in schema] == [False, False, False, True]
    data = pa.Table.from_pylist(rows, schema=schema)
    assert not len(collection.read())
    head, = data.slice(0, 513).to_batches()
    collection.append(head)
    collection.append(data.slice(513))
    store.close()
    store = CollectionStore(tmp_path, mode)
    try:
        collection = store.open_collection("entries")
        assert collection.read().equals(data)
        assert collection.read(["charge", "batch"]).equals(data.select(["charge", "batch"]))
        if mode != "sqlite":
            rows = ipc.read_index(collection.path)[1]
            assert [r["n_records"] for r in rows] == [256, 256, 1, 2]
        if mode != "ipc":
            with store.db.engine.connect() as conn:
                assert sa.inspect(conn).has_table("collection_entries") == (mode == "sqlite")
                assert conn.exec_driver_sql("SELECT count(*) FROM collection_schemas").scalar() == 1
        assert (tmp_path / "project.db").exists() == (mode != "ipc")

        with pytest.raises(ValueError, match="schema"):
            collection.append(pa.table({"batch": [1]}))
        bad = data.slice(0, 1).set_column(0, schema.field("batch"), pa.array([None], pa.int32()))
        with pytest.raises(ValueError, match="null"):
            collection.append(bad)
        assert len(collection.read()) == 515
    finally:
        store.close()


def test_integer_width_and_unsupported_types(tmp_path):
    class Wide(BaseModel):
        batch: Int64

    class Unsupported(BaseModel):
        nested: list[int]

    narrow = arrow_schema(compile_columns(Entry))
    assert arrow_schema(compile_columns(Wide)).field("batch").type == pa.int64()
    with pytest.raises((pa.ArrowInvalid, OverflowError)):
        pa.array([1 << 31], narrow.field("batch").type)
    with pytest.raises((pa.ArrowInvalid, OverflowError)):
        pa.array([-1], narrow.field("local_id").type)
    with pytest.raises(TypeError, match="unsupported storage type"):
        compile_columns(Unsupported)

    store = CollectionStore(tmp_path, "sqlite")
    try:
        collection = store.create_collection("entries", model=Entry, key=("batch", "local_id"))
        values = dict(batch=1 << 31, local_id=1, record=b"x", charge=None)
        with pytest.raises(sa.exc.IntegrityError), store.db.engine.begin() as conn:
            conn.execute(collection.table.insert(), values)
        assert len(collection.read()) == 0
    finally:
        store.close()
