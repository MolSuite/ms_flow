"""SQLite backend for declared tables, with optional volume storage for binary columns."""
from __future__ import annotations

import json
from typing import Literal

import numpy as np
import pyarrow as pa
import sqlalchemy as sa
from sqlalchemy.dialects.sqlite import insert

from ms_flow.core.data import catalog
from ms_flow.core.data.groups import DOMAIN, KEY
from ms_flow.core.data.idset import IdSet
from ms_flow.core.database import resolve_project_store
from ms_flow.table import Expr, _ident, col, top

STORAGE_MODES = ("sqlite", "sqlite+volumes", "strata")
StorageMode = Literal["sqlite", "sqlite+volumes", "strata"]
_TYPES = {
    pa.int32(): sa.Integer, pa.uint32(): sa.Integer, pa.int64(): sa.BigInteger,
    pa.float32(): sa.Float, pa.float64(): sa.Float, pa.bool_(): sa.Boolean,
    pa.string(): sa.Text, pa.large_string(): sa.Text, pa.binary(): sa.LargeBinary,
    pa.large_binary(): sa.LargeBinary,
}


class _SQLiteTable:
    def __init__(self, project, name, schema, *, mode, key=(), indexes=None):
        if not name.isidentifier():
            raise ValueError(f"invalid SQLite table name {name!r}")
        self.db, self.name, self.schema = resolve_project_store(project), name, schema
        self.mode, self.key, self.indexes = mode, tuple(key), dict(indexes or {})
        fields = schema.names[1:]
        self._blobs = {n for n in fields if mode == "sqlite+volumes"
                       and (pa.types.is_binary(schema.field(n).type) or pa.types.is_large_binary(schema.field(n).type))}
        if set(self.key) & self._blobs:
            raise ValueError("a natural key cannot use a binary column stored in volumes")
        if any(name not in fields for name in self.key) or len(self.key) != len(set(self.key)):
            raise ValueError("the natural key needs distinct columns from the declaration")
        if any(name not in fields or kind not in ("value", "sorted") for name, kind in self.indexes.items()):
            raise ValueError("an index needs a declared column and a value or sorted kind")
        unknown = [f for f in schema if f.type not in _TYPES]
        if unknown:
            raise TypeError(f"unsupported SQLite columns: {unknown}")

        meta = sa.MetaData()
        if self._blobs:
            sa.Table("ms_payloads", meta, sa.Column(KEY, sa.Integer, primary_key=True))
        columns = [sa.Column(KEY, sa.Integer, primary_key=True)]
        for name in fields:
            field = schema.field(name)
            if name in self._blobs:
                columns.append(sa.Column(name, sa.BigInteger, sa.ForeignKey("ms_payloads.id"), nullable=field.nullable))
            else:
                columns.append(sa.Column(name, _TYPES[field.type], nullable=field.nullable))
        self._table = table = sa.Table(f"table_{self.name}", meta, *columns, sqlite_autoincrement=True)
        if self.key:
            table.append_constraint(sa.UniqueConstraint(*self.key))
        for name in self.indexes:
            sa.Index(f"{table.name}_{name}_idx", table.c[name])

    def _declare(self):
        spec = json.dumps({"schema": self.schema.serialize().to_pybytes().hex(),
                           "key": self.key, "indexes": self.indexes}, sort_keys=True)
        with self.db.publish():
            prefix = f"{self.name}:"
            with self.db.engine.connect() as conn:
                grouped = conn.exec_driver_sql(
                    "SELECT 1 FROM ms_collections WHERE domain=? AND substr(name, 1, ?)=? LIMIT 1",
                    (DOMAIN, len(prefix), prefix),
                ).first()
            if grouped:
                raise ValueError(f"{self.name!r} already has Strata groups")
            current = catalog.get_collection(self.db, self.name)
            if current is None:
                catalog.ensure_collection(self.db, self.name, domain="table", mode=self.mode, spec_json=spec)
            elif (current["domain"], current["mode"], current["spec_json"]) != ("table", self.mode, spec):
                raise ValueError(f"{self.name!r} is already declared with a different schema or mode")
            with self.db.engine.begin() as conn:
                self._table.create(conn, checkfirst=True)
        return self

    def upsert(self, data: pa.Table | pa.RecordBatch) -> np.ndarray:
        if isinstance(data, pa.RecordBatch):
            data = pa.Table.from_batches([data])
        data = data.cast(pa.schema([self.schema.field(name) for name in data.column_names]))
        ids = []
        with self.db.publish(), self.db.get_session() as session:
            for batch in data.to_batches(max_chunksize=4096):
                rows = batch.to_pylist()
                self._pack(session, rows)
                ids.extend(self._write(session.connection(), rows, data.column_names))
            session.commit()
        return np.asarray(ids, dtype=np.int64)

    def _pack(self, session, rows):
        if not self._blobs:
            return
        from ms_flow.payloads import Payload

        slots = [(row, name) for row in rows for name in sorted(self._blobs) if row.get(name) is not None]
        ids = self.db.payloads.put(session, (Payload(row[name], kind=name, series=self.name[:16]) for row, name in slots))
        for (row, name), pid in zip(slots, ids):
            row[name] = pid

    def _write(self, conn, rows, names):
        table = self._table
        identifiers = [row.get(KEY) for row in rows]
        fields = [name for name in names if name != KEY]
        explicit = all(value is not None and value >= 0 for value in identifiers)
        if explicit and all(f.nullable or f.name in names for f in self.schema):
            stmt = insert(table)
            if fields:
                stmt = stmt.on_conflict_do_update(index_elements=[KEY], set_={n: stmt.excluded[n] for n in fields})
            else:
                stmt = stmt.on_conflict_do_nothing(index_elements=[KEY])
            conn.execute(stmt, rows)
            return identifiers

        for at, row in enumerate(rows):
            row_id = row.pop(KEY, None)
            if row_id is None or row_id < 0:
                if missing := set(self.key) - row.keys():
                    raise ValueError(f"{self.name}: the key columns {sorted(missing)} are missing")
                row_id = None
                if self.key and all(row[n] is not None for n in self.key):
                    row_id = conn.execute(sa.select(table.c.id).where(
                        *(table.c[n] == row[n] for n in self.key))).scalar()
            if row_id is not None and row:
                updated = conn.execute(table.update().where(table.c.id == row_id).values(row)).rowcount
                if updated:
                    identifiers[at] = row_id
                    continue
            if row_id is not None and not row:
                identifiers[at] = row_id
                continue
            if row_id is not None:
                row[KEY] = row_id
            identifiers[at] = conn.execute(table.insert().values(row).returning(table.c.id)).scalar_one()
        return identifiers

    def _projection(self, columns):
        names = self.schema.names if columns is None else [KEY, *dict.fromkeys(n for n in columns if n != KEY)]
        return pa.schema([self.schema.field(n) for n in names])

    def _where(self, where, ids):
        if where is not None:
            self._projection(where.columns)
        if ids is not None:
            picked = col(KEY).in_ids(ids)
            where = picked if where is None else where & picked
        if where is None:
            return "", ()
        sql, args = where.to_sql()
        return f" WHERE {sql}", args

    def _rows(self, schema, where, ids, order=(), limit=None):
        names = ", ".join(map(_ident, schema.names))
        clause, params = self._where(where, ids)
        query = f"SELECT {names} FROM {_ident(self._table.name)}{clause}"
        terms = []
        for expr, direction in order:
            self._projection(expr.columns)
            sql, bound = expr.to_sql()
            terms.append(f"{sql} {'DESC' if direction == 'descending' else 'ASC'}")
            params += bound
        query += " ORDER BY " + ", ".join([*terms, _ident(KEY)])
        if limit is not None:
            query += " LIMIT ?"
            params += (limit,)
        with self.db.engine.connect() as conn:
            cursor = conn.exec_driver_sql(query, params).mappings()
            booleans = [field.name for field in schema if pa.types.is_boolean(field.type)]
            while rows := cursor.fetchmany(4096):
                rows = [dict(row) for row in rows]
                blobs = self._blobs.intersection(schema.names)
                wanted = {row[name] for row in rows for name in blobs if row[name] is not None}
                if wanted:
                    data = self.db.payloads.get_many(wanted)
                    for row in rows:
                        for name in blobs:
                            if row[name] is not None:
                                row[name] = data[row[name]]
                for row in rows:
                    for name in booleans:
                        if row[name] is not None:
                            row[name] = bool(row[name])
                yield pa.RecordBatch.from_pylist(rows, schema=schema)

    def scan(self, columns=None, *, where=None, ids=None) -> pa.RecordBatchReader:
        schema = self._projection(columns)
        if where is not None and where.columns & self._blobs:
            tested = self._projection([*schema.names, *sorted(where.columns - set(schema.names))])
            batches = (batch.filter(where.mask(batch)).select(schema.names) for batch in self._rows(tested, None, ids))
        else:
            batches = self._rows(schema, where, ids)
        return pa.RecordBatchReader.from_batches(schema, batches)

    def read(self, columns=None, *, where=None, ids=None) -> pa.Table:
        return self.scan(columns, where=where, ids=ids).read_all()

    def top(self, order, n, columns=None, *, where=None, ids=None) -> pa.Table:
        schema = self._projection(columns)
        order = [(col(expr) if isinstance(expr, str) else expr, direction) for expr, direction in order]
        tested = set().union(*(expr.columns for expr, _ in order))
        if where is not None:
            tested |= where.columns
        if tested & self._blobs:
            batches = self.scan([*schema.names, *sorted(tested - set(schema.names))], where=where, ids=ids)
            best = top((pa.Table.from_batches([batch]) for batch in batches), order, n)
            return schema.empty_table() if best is None else best.select(schema.names)
        return pa.Table.from_batches(self._rows(schema, where, ids, order, max(0, n)), schema=schema)

    def ids(self, where=None, *, ids=None) -> IdSet:
        return IdSet.from_ids(self.read([], where=where, ids=ids)[KEY])

    def count(self, where=None, *, ids=None) -> int:
        if where is not None and where.columns & self._blobs:
            return sum(batch.num_rows for batch in self.scan([], where=where, ids=ids))
        clause, args = self._where(where, ids)
        with self.db.engine.connect() as conn:
            return conn.exec_driver_sql(f"SELECT count(*) FROM {_ident(self._table.name)}{clause}", args).scalar_one()

    def delete(self, ids) -> int:
        with self.db.publish():
            if isinstance(ids, Expr):
                ids = self.ids(ids)
            elif not isinstance(ids, IdSet):
                ids = IdSet.from_ids(ids)
            clause, args = self._where(None, ids)
            with self.db.engine.begin() as conn:
                return conn.exec_driver_sql(f"DELETE FROM {_ident(self._table.name)}{clause}", args).rowcount


def open_sql_table(project, name, declaration):
    spec = json.loads(declaration["spec_json"])
    schema = pa.ipc.read_schema(pa.BufferReader(bytes.fromhex(spec["schema"])))
    return _SQLiteTable(project, name, schema, mode=declaration["mode"], key=spec["key"], indexes=spec["indexes"])
