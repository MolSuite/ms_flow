"""Prototype of the proposed collection API using the actual storage engines.

A collection uses one IPC data file plus its IPC index in this experiment.
"""
from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path

import pyarrow as pa
import sqlalchemy as sa

from ms_flow.collection_schema import Column, arrow_schema, compile_columns, sql_table
from ms_flow.core.data import container as ipc
from ms_flow.core.database import ProjectStore
from ms_flow.engine.journal import own


class CollectionStore:
    def __init__(self, root, mode):
        if mode not in ("ipc", "sqlite", "strata"):
            raise ValueError("unsupported storage mode")
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.mode = mode
        self.db = ProjectStore.open_at(self.root / "project.db") if mode != "ipc" else None

    def close(self):
        if self.db is not None:
            self.db.disconnect()

    def create_collection(self, name, *, model, key=(), records_per_shard=256):
        if not name.isidentifier() or records_per_shard < 1:
            raise ValueError("invalid collection name or shard size")
        columns = compile_columns(model)
        table = sql_table(f"collection_{name}", columns, key)
        # Validate the Arrow mapping before persisting a definition.
        if self.mode != "sqlite":
            ipc.check_schema(arrow_schema(columns))
        spec = json.dumps(dict(columns=[asdict(c) for c in columns], key=key, shard_rows=records_per_shard))
        if self.db is None:
            with (self.root / f"{name}.json").open("x") as f:
                f.write(spec)
        else:
            with self.db.engine.begin() as conn:
                conn.exec_driver_sql("BEGIN IMMEDIATE")
                conn.exec_driver_sql("CREATE TABLE IF NOT EXISTS collection_schemas "
                                     "(name TEXT PRIMARY KEY, spec TEXT NOT NULL)")
                conn.exec_driver_sql("INSERT INTO collection_schemas VALUES (?, ?)", (name, spec))
                if self.mode == "sqlite":
                    table.create(conn)
        return self.open_collection(name)

    def open_collection(self, name):
        if not name.isidentifier():
            raise ValueError("invalid collection name")
        if self.db is None:
            value = (self.root / f"{name}.json").read_text()
        else:
            with self.db.engine.connect() as conn:
                value = conn.exec_driver_sql("SELECT spec FROM collection_schemas WHERE name=?", (name,)).scalar_one()
        spec = json.loads(value)
        return Collection(self, name, tuple(Column(**c) for c in spec["columns"]), spec["key"], spec["shard_rows"])


class Collection:
    def __init__(self, store, name, columns, key, shard_rows):
        self.store = store
        self.path = store.root / f"{name}.arrows"
        self.schema = arrow_schema(columns)
        self.table = sql_table(f"collection_{name}", columns, key) if store.mode == "sqlite" else None
        self.shard_rows = shard_rows

    def append(self, data):
        if isinstance(data, pa.RecordBatch):
            data = pa.Table.from_batches([data])
        if not isinstance(data, pa.Table) or not data.schema.equals(self.schema):
            raise ValueError("incoming batch schema differs from the collection schema")
        if any(not f.nullable and data[f.name].null_count for f in self.schema):
            raise ValueError("null in a required column")
        if not len(data):
            return
        if self.table is not None:
            with self.store.db.engine.begin() as conn:
                for batch in data.to_batches(max_chunksize=4096):
                    conn.execute(self.table.insert(), batch.to_pylist())
            return
        lock = own(self.path.with_suffix(".lock"))
        try:
            app = (ipc.Appender(self.path) if self.path.exists()
                   else ipc.Appender.create(self.path, self.schema))
            base = sum(row["n_records"] for row in app.rows)
            def shards():
                for i in range(0, len(data), self.shard_rows):
                    part = data.slice(i, self.shard_rows)
                    yield ipc.encode(self.schema, part.to_batches(),
                                     dict(base_id=base + i, slot_count=len(part), n_records=len(part)))
            app.commit(shards())
        finally:
            lock.close()

    def read(self, columns=None):
        schema = self.schema if columns is None else pa.schema([self.schema.field(name) for name in columns])
        if self.table is not None:
            with self.store.db.engine.connect() as conn:
                query = sa.select(*(self.table.c[f.name] for f in schema))
                rows = conn.execute(query).mappings().all()
            return pa.Table.from_pylist(rows, schema=schema)
        if not self.path.exists():
            return pa.Table.from_batches([], schema=schema)
        info, index = ipc.read_index(self.path)
        return ipc.read_table(self.path, info, index, columns)
