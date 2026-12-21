from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence, TypeVar
from collections import OrderedDict
from contextlib import contextmanager, suppress
from contextvars import ContextVar
import itertools
import os
import sqlite3
import threading

from sqlalchemy import column as sql_column, inspect, insert as sql_insert, text as sql_text, update as sql_update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import NoSuchTableError
from sqlmodel import Session, SQLModel, func, select as sql_select

from ms_flow.core.database.base import BaseSQLiteDB, ProjectTablesDB
from ms_flow.core.database.project_records import (
    ProjectBulkInsertRequest,
    ProjectBulkInsertResult,
    ProjectCommitKey,
    ProjectCommitReceipt,
    ProjectGraphInsertRequest,
    ProjectGraphInsertResult,
    ProjectReadQuery,
    ProjectStoreCapabilities,
)
from ms_flow.core.database.project_store_ops import _ProjectStoreSqliteOps
from ms_flow.core.database.sqlite_utils import compile_subquery_sql


_PROJECT_STORE_CACHE: "OrderedDict[str, ProjectStore]" = OrderedDict()
_PROJECT_STORE_CACHE_LOCK = threading.Lock()
_PROJECT_STORE_CACHE_MAX = 8
_PAYLOADS_LOCK = threading.Lock()
_STAMP_LOCK = threading.Lock()
_STAMP_SERIAL = itertools.count()
ModelT = TypeVar("ModelT", bound=SQLModel)
_PUBLICATION = ContextVar("project_publication", default=None)


class _Publication:
    """Connection used by the catalog helpers during one atomic publication."""

    def __init__(self, owner, connection):
        self.owner, self.connection = owner, connection
        self.created: list[Path] = []
        self.retired: list[Path] = []
        self.on_commit: list[Callable[[], None]] = []
        # Run newest first before the rollback, while the write lock is still held: what a
        # writer appended to a file the catalog already names is cut back.
        self.on_rollback: list[Callable[[], None]] = []

    @contextmanager
    def connect(self):
        yield self.connection

    @contextmanager
    def begin(self):
        with self.connection.begin_nested():
            yield self.connection


def subquery_clause(spec: Any, *, null_safe: bool):
    """QuerySpec -> SQLAlchemy clause reusable by the model compiler.

    QuerySpec compiles with positional `?` parameters; SQLAlchemy needs named ones. The
    conversion is literal because QuerySpec never emits text literals: every value is bound
    and identifiers are normalised.
    """
    sql, params = compile_subquery_sql(spec, null_safe=null_safe)
    col = str((getattr(spec, "fields", None) or ("",))[0]).split(".")[-1]
    chunks = sql.split("?")
    if len(chunks) - 1 != len(params):
        raise ValueError("Subquery placeholder count does not match its parameters.")
    binds: dict[str, Any] = {}
    rendered = chunks[0]
    for index, chunk in enumerate(chunks[1:]):
        name = f"__sq_{index}"
        binds[name] = params[index]
        rendered += f":{name}{chunk}"
    # `.columns()` turns the text into a typed SELECT: SQLAlchemy renders it as a
    # subquery (`IN (SELECT ...)`), not as a list of expressions.
    return sql_text(rendered).bindparams(**binds).columns(sql_column(col))


class LayoutMismatch(ValueError):
    """The project already contains data written with a different layout."""


def _readonly_uri(db_path: Path) -> str:
    """A read-only SQLite URI for ``db_path``. On a read-only mount (an HPC share) SQLite cannot make
    a WAL file's -shm there; with no pending WAL the file is whole, so it is read as immutable."""
    # ponytail: immutable = a writer on another host is not seen while open; reopen to see it
    wal = db_path.with_name(db_path.name + "-wal")
    immutable = not os.access(db_path.parent, os.W_OK) and not wal.exists()
    return f"{db_path.as_uri()}?mode=ro" + ("&immutable=1" if immutable else "")


class ProjectStore:
    """SQLite store for project data and artifacts.

    This object owns the `project.db` connection lifecycle and exposes the
    optimized project write/read operations.
    """

    _OUTPUT_COMMIT_TABLE = "ms_commits"

    def __init__(
        self,
        db_path: Path | str | "ProjectStore" | None = None,
        *,
        auto_setup: bool = False,
        tables=None,
        storage_mode: str | None = None,
    ):
        if isinstance(db_path, ProjectStore):
            self.__dict__ = db_path.__dict__
            return
        self.project_dir: Path | None = None
        self._sqlite = _ProjectSQLiteHandle(db_path=None, auto_setup=False, tables=tables, storage_mode=storage_mode)
        self._ops = _ProjectStoreSqliteOps(self)
        if db_path is not None:
            self.set_db_path(db_path)
            if auto_setup:
                self.setup()

    def ensure_tables(self, *models_or_tables) -> None:
        """Create any missing SQLModel/Table definitions on demand."""
        from ms_flow.core.database.base import ensure_project_tables

        ensure_project_tables(self.engine, *models_or_tables)

    def table_columns(self, name: str) -> set[str]:
        """Names of the columns in a catalog table, or an empty set for a missing table."""
        with self.engine.connect() as conn:
            try:
                return {column["name"] for column in inspect(conn).get_columns(name)}
            except NoSuchTableError:
                return set()

    def project_metadata(self, key: str) -> str | None:
        """Read one value from the project catalog's key-value metadata."""
        with self.engine.connect() as conn:
            return conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (key,)).scalar()

    def claim_layout(self, app: str, layout: str) -> None:
        """Claim an empty Strata project, or verify its existing layout mark."""
        key = f"{app}.layout"
        with self.publish(), self.engine.connect() as conn:
            found = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (key,)).scalar()
            if found == layout:
                return
            if found is not None or next(Path(self.db_path).parent.rglob("*.arrows"), None) is not None:
                raise LayoutMismatch(f"Project layout for {app!r} is {found!r}, expected {layout!r}.")
            conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES (?, ?)", (key, layout))

    def allocate_sequence(self, name: str, count: int = 1) -> int:
        """Reserve a contiguous range and return its first positive ID."""
        count = max(1, int(count))
        with self.engine.begin() as conn:
            end = conn.exec_driver_sql(
                "INSERT INTO ms_project_meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = CAST(value AS INTEGER) + excluded.value "
                "RETURNING value",
                (f"seq:{name}", count),
            ).scalar_one()
        return int(end) - count + 1

    @classmethod
    def open_at(cls, db_path: Path | str, *, tables=None, storage_mode: str | None = None) -> "ProjectStore":
        store = cls(db_path, tables=tables, storage_mode=storage_mode)
        store.setup()
        return store

    @classmethod
    def open_readonly(cls, db_path: Path | str) -> "ProjectStore":
        """Read an existing catalog without running project setup or migrations."""
        from sqlalchemy import create_engine
        from ms_flow.core.database.base import _check_project_schema, create_session_factory

        store = cls(db_path)
        if not store.db_path.is_file():
            raise FileNotFoundError(store.db_path)
        uri = _readonly_uri(store.db_path)
        engine = create_engine("sqlite://", creator=lambda: sqlite3.connect(
            uri, uri=True, check_same_thread=False, timeout=30.0))
        try:
            with engine.connect() as conn:
                _check_project_schema(conn, store.db_path)
        except BaseException:
            engine.dispose()
            raise
        store._sqlite.engine = engine
        store._sqlite._session_factory = create_session_factory(engine)
        return store

    @classmethod
    def open_cached(cls, db_path: Path | str) -> "ProjectStore":
        resolved = Path(db_path).expanduser().resolve()
        key = str(resolved)
        with _PROJECT_STORE_CACHE_LOCK:
            cached = _PROJECT_STORE_CACHE.get(key)
            if cached is not None:
                _PROJECT_STORE_CACHE.move_to_end(key)
                return cached
            store = cls.open_at(resolved)
            _PROJECT_STORE_CACHE[key] = store
            while len(_PROJECT_STORE_CACHE) > _PROJECT_STORE_CACHE_MAX:
                _, evicted = _PROJECT_STORE_CACHE.popitem(last=False)
                evicted.dispose()
            return store

    @staticmethod
    def clear_cached_stores() -> None:
        with _PROJECT_STORE_CACHE_LOCK:
            for store in _PROJECT_STORE_CACHE.values():
                store.dispose()
            _PROJECT_STORE_CACHE.clear()

    @staticmethod
    def resolve_db_path(path: Path | str) -> Path:
        resolved = Path(path).expanduser().resolve()
        if resolved.name == "project.db":
            return resolved
        return resolved / "project.db"

    @staticmethod
    def commit_key_from_extras(extras: dict[str, Any]) -> ProjectCommitKey | None:
        sink_key = str(extras.get("molsuite_output_sink_key") or "").strip()
        commit_key = str(extras.get("molsuite_output_commit_key") or "").strip()
        if not sink_key or not commit_key:
            return None
        return ProjectCommitKey(sink_key=sink_key, commit_key=commit_key)

    def output_commits_exist(self, sink_key: str, commit_keys: Sequence[str]) -> set[str]:
        normalized_sink_key = str(sink_key or "").strip()
        keys = [str(key) for key in commit_keys if str(key or "").strip()]
        if not normalized_sink_key or not keys:
            return set()
        placeholders = ", ".join("?" for _ in keys)
        with self.get_session() as session:
            conn = session.connection()
            conn.exec_driver_sql(
                f"""
                CREATE TABLE IF NOT EXISTS {self._OUTPUT_COMMIT_TABLE} (
                    sink_key TEXT NOT NULL,
                    commit_key TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    row_count INTEGER NOT NULL DEFAULT 0,
                    committed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (sink_key, commit_key)
                )
                """
            )
            rows = conn.exec_driver_sql(
                f"""
                SELECT commit_key
                FROM {self._OUTPUT_COMMIT_TABLE}
                WHERE sink_key = ? AND commit_key IN ({placeholders})
                """,
                (normalized_sink_key, *keys),
            ).all()
        return {str(row[0]) for row in rows}

    @property
    def capabilities(self) -> ProjectStoreCapabilities:
        return self._ops.capabilities

    def read_rows(self, query: ProjectReadQuery) -> list[dict[str, Any]]:
        return self._ops.read_rows(query)

    def read_arrow(self, query: ProjectReadQuery, *, decode: bool = False):
        """Read a catalog query as Arrow, optionally decoding declared column converters."""
        return self._ops.read_arrow(query, decode=decode)

    def count_rows(self, query: ProjectReadQuery) -> int:
        return self._ops.count_rows(query)

    def bulk_insert_rows(self, request: ProjectBulkInsertRequest) -> ProjectBulkInsertResult:
        return self._ops.bulk_insert_rows(request)

    def insert_graph(self, request: ProjectGraphInsertRequest) -> ProjectGraphInsertResult:
        return self._ops.insert_graph(request)

    def has_commit_receipt(self, commit_key: ProjectCommitKey) -> bool:
        return self._ops.has_commit_receipt(commit_key)

    def record_commit_receipt(self, receipt: ProjectCommitReceipt) -> None:
        self._ops.record_commit_receipt(receipt)

    def record_commit_receipts(self, receipts: Sequence[ProjectCommitReceipt]) -> None:
        rows = [
            (
                str(receipt.sink_key or "").strip(),
                str(receipt.commit_key or "").strip(),
                str(receipt.target_name or "").strip() or "__unknown__",
                int(receipt.row_count or 0),
            )
            for receipt in receipts
            if str(receipt.sink_key or "").strip() and str(receipt.commit_key or "").strip()
        ]
        if not rows:
            return
        with self.get_session() as session:
            conn = session.connection()
            conn.exec_driver_sql(
                f"""
                CREATE TABLE IF NOT EXISTS {self._OUTPUT_COMMIT_TABLE} (
                    sink_key TEXT NOT NULL,
                    commit_key TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    row_count INTEGER NOT NULL DEFAULT 0,
                    committed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (sink_key, commit_key)
                )
                """
            )
            conn.exec_driver_sql(
                f"""
                INSERT OR IGNORE INTO {self._OUTPUT_COMMIT_TABLE} (
                    sink_key,
                    commit_key,
                    table_name,
                    row_count
                ) VALUES (?, ?, ?, ?)
                """,
                rows,
            )
            session.commit()

    def persist_output_spec(self, spec: Any, data: Any, *, commit_key: ProjectCommitKey | None = None) -> dict[str, Any]:
        from collections.abc import Mapping
        from ms_flow.core.data.contracts import DataContractError

        if getattr(spec, "mode", "insert") == "graph":
            if not isinstance(data, Mapping):
                raise DataContractError("Graph project output requires a mapping payload keyed by node name.")
            payload: dict[str, list[dict[str, Any]]] = {}
            for node_name, rows in dict(data).items():
                if isinstance(rows, Mapping):
                    payload[str(node_name)] = [dict(rows)]
                elif isinstance(rows, list):
                    payload[str(node_name)] = [dict(item) for item in rows]
                elif rows in (None, ()):
                    payload[str(node_name)] = []
                else:
                    raise DataContractError(
                        f"Graph project output node '{node_name}' requires dict or list[dict] payload."
                    )
            result = self.insert_graph(
                ProjectGraphInsertRequest(
                    graph_meta=dict(getattr(spec, "meta", {}) or {}),
                    payload=payload,
                    commit_key=commit_key,
                )
            )
            return dict(result.metadata)

        if isinstance(data, dict):
            rows = (dict(data),)
        elif isinstance(data, list):
            rows = tuple(dict(item) for item in data)
        else:
            raise DataContractError("Project DbOutputSpec writes require dict or list[dict] payload.")
        result = self.bulk_insert_rows(
            ProjectBulkInsertRequest(
                table_name=spec.table,
                rows=rows,
                columns=tuple(spec.columns),
                model_path=spec.model_path,
                write_mode=spec.write_mode,
                conflict_keys=tuple(spec.conflict_keys),
                validate_model=spec.validate_model,
                commit_key=commit_key,
            )
        )
        return dict(result.metadata)

    @property
    def engine(self) -> Any:
        return self.publication or self._sqlite.engine

    @property
    def publication(self):
        active = _PUBLICATION.get()
        return active if active is not None and active.owner is self._sqlite else None

    @contextmanager
    def publish(self):
        """Commit catalog writes together. New container files become visible at commit."""
        if self.publication is not None:
            yield
            return
        with self._sqlite.engine.connect() as conn:
            conn.exec_driver_sql("BEGIN IMMEDIATE")
            active = _Publication(self._sqlite, conn)
            token = _PUBLICATION.set(active)
            try:
                yield
            except BaseException:
                for job in reversed(active.on_rollback):
                    with suppress(Exception):  # ponytail: a tail left here is cut by the next open
                        job()
                for path in active.created:
                    with suppress(OSError):
                        path.unlink(missing_ok=True)
                conn.rollback()
                raise
            else:
                conn.commit()
            finally:
                _PUBLICATION.reset(token)
        for path in active.retired:
            with suppress(OSError):
                path.unlink(missing_ok=True)
        for job in active.on_commit:
            job()

    def change_stamp(self) -> tuple[int, int] | None:
        """A value that is another one after any commit to the project, by any process: what was
        read at a stamp still holds while the stamp is the same. None inside a publication, whose
        reads see what may still roll back.

        Comparable only between calls on this store while it stays open.
        """
        if self.publication is not None:
            return None
        with _STAMP_LOCK:
            kept = self.__dict__.get("_stamp")
            if kept is None or kept[0] != self.db_path:
                self._close_stamp()
                # Its own connection, never written through: `data_version` counts the others' commits.
                kept = self._stamp = (self.db_path, next(_STAMP_SERIAL), sqlite3.connect(
                    _readonly_uri(self.db_path), uri=True, check_same_thread=False))
            return kept[1], kept[2].execute("PRAGMA data_version").fetchone()[0]

    def _close_stamp(self):
        if (kept := self.__dict__.pop("_stamp", None)) is not None:
            kept[2].close()

    def after_commit(self, job: Callable[[], None]) -> None:
        """Run ``job`` once the current publication commits (now, outside one; never on rollback).

        For work a rollback must not see done: deleting files, releasing what the rows held.
        """
        if active := self.publication:
            active.on_commit.append(job)
        else:
            job()

    def publish_results(self, sink_key: str, pairs: Sequence, write) -> None:
        """Publish a batch and its per-chunk receipts in the same catalog transaction."""
        from ms_flow.core.keys import content_key

        results = {content_key(key).hex(): result for key, result in pairs}
        if not results:
            return
        with self.publish():
            committed = self.output_commits_exist(sink_key, tuple(results))
            pending = {key: result for key, result in results.items() if key not in committed}
            if pending:
                write(list(pending.values()))
                self.record_commit_receipts([
                    ProjectCommitReceipt(sink_key, key, "strata") for key in pending
                ])

    @property
    def db_path(self) -> Path | None:
        return self._sqlite.db_path

    def connect(self, project_dir: Path):
        normalized_dir = Path(project_dir).expanduser().resolve()
        normalized_dir.mkdir(parents=True, exist_ok=True)
        self.connect_path(normalized_dir / "project.db", project_dir=normalized_dir)

    def connect_path(self, db_path: Path | str, *, project_dir: Path | None = None):
        normalized_dir = Path(project_dir).expanduser().resolve() if project_dir is not None else None
        resolved_db_path = ProjectStore.resolve_db_path(db_path)
        if self.engine is not None and self.db_path == resolved_db_path:
            self.project_dir = normalized_dir
            return
        self.disconnect()
        self.project_dir = normalized_dir
        self._sqlite.set_db_path(resolved_db_path)
        self._sqlite.setup()

    @property
    def payloads(self):
        """The project's `PayloadStore` (`volumes/` next to project.db), made on first use.

        The sinks write the `Payload`s of their rows through it, in the transaction of the rows.
        """
        with _PAYLOADS_LOCK:
            store = self.__dict__.get("_payloads")
            if store is None or store.engine is not self._sqlite.engine:
                from ms_flow.payloads import PayloadStore

                self._close_payloads()
                store = self._payloads = PayloadStore(self, engine=self._sqlite.engine)
            return store

    def _close_payloads(self):
        store = self.__dict__.pop("_payloads", None)
        if store is not None:
            store.close()

    def disconnect(self):
        self._close_payloads()
        with _STAMP_LOCK:
            self._close_stamp()
        self._sqlite.dispose()
        self._sqlite.db_path = None
        self.project_dir = None

    def get_session(self):
        if active := self.publication:
            return Session(bind=active.connection, autoflush=False, join_transaction_mode="create_savepoint")
        return self._sqlite.get_session()

    def reconnect(self):
        with _STAMP_LOCK:
            self._close_stamp()
        self._sqlite.reconnect()

    def dispose(self):
        self._close_payloads()
        with _STAMP_LOCK:
            self._close_stamp()
        self._sqlite.dispose()

    def setup(self):
        self._sqlite.setup()

    def set_db_path(self, db_path: Path | str):
        self._sqlite.set_db_path(ProjectStore.resolve_db_path(db_path))

    # Transitional CRUD helpers. Hot write paths should use bulk_insert_rows().
    @staticmethod
    def _resolve_model_field(model: type[ModelT], field_name: str):
        name = str(field_name or "").strip()
        if not name:
            raise ValueError("Field name cannot be empty.")
        if not hasattr(model, name):
            raise ValueError(f"Unknown field '{name}' for model {model.__name__}.")
        return getattr(model, name)

    @classmethod
    def _model_filter_expressions(
        cls,
        model: type[ModelT],
        filters: Mapping[str, Any] | None = None,
    ) -> list[Any]:
        expressions: list[Any] = []
        for raw_key, raw_value in (filters or {}).items():
            key = str(raw_key)
            field_name, op = key.split("__", 1) if "__" in key else (key, "eq")
            field = cls._resolve_model_field(model, field_name)
            operator = op.strip().lower()
            value = raw_value

            if operator == "eq":
                expressions.append(field == value)
            elif operator == "ne":
                expressions.append(field != value)
            elif operator == "gt":
                expressions.append(field > value)
            elif operator == "gte":
                expressions.append(field >= value)
            elif operator == "lt":
                expressions.append(field < value)
            elif operator == "lte":
                expressions.append(field <= value)
            elif operator == "in":
                values = [] if value is None else list(value) if isinstance(value, (list, tuple, set)) else [value]
                expressions.append(field.in_(values))
            elif operator == "not_in":
                if value is None:
                    continue
                values = list(value) if isinstance(value, (list, tuple, set)) else [value]
                expressions.append(~field.in_(values))
            elif operator in ("in_subquery", "not_in_subquery"):
                # Membership/state live in other tables: they are declared as a single-column
                # QuerySpec and resolved by the database. Ids are never materialised in Python.
                specs = value if isinstance(value, (list, tuple)) else [value]
                for spec in specs:
                    clause = subquery_clause(spec, null_safe=operator == "not_in_subquery")
                    expressions.append(
                        field.in_(clause) if operator == "in_subquery" else field.not_in(clause)
                    )
            elif operator == "contains":
                expressions.append(field.contains(value))
            elif operator == "startswith":
                expressions.append(field.startswith(value))
            elif operator == "endswith":
                expressions.append(field.endswith(value))
            elif operator == "is_null":
                flag = True if value is None else bool(value)
                expressions.append(field.is_(None) if flag else field.is_not(None))
            elif operator == "is_not_null":
                flag = True if value is None else bool(value)
                expressions.append(field.is_not(None) if flag else field.is_(None))
            else:
                raise ValueError(f"Unsupported filter operator '{operator}' in '{key}'.")
        return expressions

    @classmethod
    def _model_order_expressions(
        cls,
        model: type[ModelT],
        order: Sequence[Any] | None = None,
    ) -> list[Any]:
        expressions: list[Any] = []
        for raw_item in order or ():
            if not isinstance(raw_item, str):
                expressions.append(raw_item)
                continue
            item = raw_item.strip()
            if not item:
                continue
            desc = item.startswith("-")
            field_name = item[1:] if desc else item
            field = cls._resolve_model_field(model, field_name)
            expressions.append(field.desc() if desc else field.asc())
        return expressions

    @staticmethod
    def _model_row_dict(row: Any, fields: Sequence[str] | None = None) -> dict[str, Any]:
        if isinstance(row, dict):
            return dict(row) if fields is None else {name: row.get(name) for name in fields}
        if isinstance(row, SQLModel):
            dumped = row.model_dump(mode="python")
            return dumped if fields is None else {name: dumped.get(name) for name in fields}
        if fields is None:
            if hasattr(row, "_mapping"):
                return dict(row._mapping)
            return {"value": row}
        return {name: getattr(row, name, None) for name in fields}

    def insert(self, row: ModelT, *, commit: bool = True, refresh: bool = True) -> ModelT:
        with self.get_session() as session:
            session.add(row)
            if commit:
                session.commit()
            if refresh:
                session.refresh(row)
            return row

    def insert_batch(self, rows: Iterable[ModelT], *, commit: bool = True):
        rows_list = list(rows)
        if not rows_list:
            return []
        with self.get_session() as session:
            session.add_all(rows_list)
            if commit:
                session.commit()
            return rows_list

    def insert_rows(self, model: type[ModelT], rows, *, returning: str = "", ignore_conflicts: bool = False) -> list:
        """Insert catalog rows in bulk, optionally returning one field in input order."""
        data = list(rows)
        if not data:
            return []
        statement = sqlite_insert(model).on_conflict_do_nothing() if ignore_conflicts else sql_insert(model)
        if returning:
            statement = statement.returning(self._resolve_model_field(model, returning), sort_by_parameter_order=True)
        with self.get_session() as session:
            result = session.execute(statement, data)
            values = list(result.scalars()) if returning else []
            session.commit()
        return values

    def update_where(self, model: type[ModelT], *, filters: Mapping[str, Any], values: Mapping[str, Any]) -> int:
        """Update matching catalog rows without reading them back."""
        if not values:
            return 0
        statement = sql_update(model).where(*self._model_filter_expressions(model, filters)).values(**values)
        with self.get_session() as session:
            result = session.execute(statement)
            session.commit()
            return int(result.rowcount)

    def select(
        self,
        model: type[ModelT],
        *,
        filters: Mapping[str, Any] | None = None,
        order: Sequence[Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[ModelT]:
        statement = sql_select(model)
        for condition in self._model_filter_expressions(model, filters):
            statement = statement.where(condition)
        order_exprs = self._model_order_expressions(model, order)
        if order_exprs:
            statement = statement.order_by(*order_exprs)
        if offset is not None and offset > 0:
            statement = statement.offset(offset)
        if limit is not None and limit >= 0:
            statement = statement.limit(limit)
        with self.get_session() as session:
            return list(session.exec(statement).all())

    def first(
        self,
        model: type[ModelT],
        *,
        filters: Mapping[str, Any] | None = None,
        order: Sequence[Any] | None = None,
    ) -> ModelT | None:
        rows = self.select(model, filters=filters, order=order, limit=1)
        return rows[0] if rows else None

    def count(self, model: type[ModelT], *, filters: Mapping[str, Any] | None = None) -> int:
        statement = sql_select(func.count()).select_from(model)
        for condition in self._model_filter_expressions(model, filters):
            statement = statement.where(condition)
        with self.get_session() as session:
            return int(session.exec(statement).one())

    def delete(self, model: type[ModelT], *, filters: Mapping[str, Any] | None = None) -> int:
        rows = self.select(model, filters=filters)
        if not rows:
            return 0
        with self.get_session() as session:
            for row in rows:
                attached = session.merge(row)
                session.delete(attached)
            session.commit()
        return len(rows)

    def execute(self, statement):
        with self.get_session() as session:
            result = session.exec(statement)
            try:
                return result.all()
            except Exception:
                return result

    def stream(
        self,
        model: type[ModelT],
        *,
        filters: Mapping[str, Any] | None = None,
        order: Sequence[Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        yield_per: int = 1000,
    ) -> Iterable[ModelT]:
        statement = sql_select(model)
        for condition in self._model_filter_expressions(model, filters):
            statement = statement.where(condition)
        order_exprs = self._model_order_expressions(model, order)
        if order_exprs:
            statement = statement.order_by(*order_exprs)
        if offset is not None and offset > 0:
            statement = statement.offset(offset)
        if limit is not None and limit >= 0:
            statement = statement.limit(limit)
        statement = statement.execution_options(yield_per=yield_per)
        with self.get_session() as session:
            for row in session.exec(statement):
                yield row

    def select_rows(
        self,
        model: type[ModelT],
        *,
        fields: Sequence[str] | None = None,
        filters: Mapping[str, Any] | None = None,
        order: Sequence[Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[dict[str, Any]]:
        rows = self.select(model, filters=filters, order=order, limit=limit, offset=offset)
        return [self._model_row_dict(row, fields=fields) for row in rows]

    def stream_rows(self, *args, **kwargs):
        if args and args[0].__class__.__name__ == "ProjectReadQuery":
            return self._ops.stream_rows(*args, **kwargs)
        return self.stream_model_rows(*args, **kwargs)

    def stream_model_rows(
        self,
        model: type[ModelT],
        *,
        fields: Sequence[str] | None = None,
        filters: Mapping[str, Any] | None = None,
        order: Sequence[Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        yield_per: int = 1000,
    ) -> Iterable[dict[str, Any]]:
        for row in self.stream(
            model,
            filters=filters,
            order=order,
            limit=limit,
            offset=offset,
            yield_per=yield_per,
        ):
            yield self._model_row_dict(row, fields=fields)

    def page_after(
        self,
        model: type[ModelT],
        *,
        cursor_field: str = "id",
        after: Any = None,
        limit: int = 1000,
        filters: Mapping[str, Any] | None = None,
        fields: Sequence[str] | None = None,
        ascending: bool = True,
    ) -> tuple[list[dict[str, Any]], Any]:
        self._resolve_model_field(model, cursor_field)
        merged_filters = dict(filters or {})
        if after is not None:
            op = "gt" if ascending else "lt"
            merged_filters[f"{cursor_field}__{op}"] = after
        order = [cursor_field if ascending else f"-{cursor_field}"]
        effective_fields = list(fields or [])
        include_cursor = cursor_field not in effective_fields
        if include_cursor:
            effective_fields.append(cursor_field)
        rows = self.select_rows(
            model,
            fields=effective_fields,
            filters=merged_filters or None,
            order=order,
            limit=max(1, int(limit)),
        )
        if not rows:
            return [], after
        next_cursor = rows[-1].get(cursor_field)
        if include_cursor:
            for row in rows:
                row.pop(cursor_field, None)
        return rows, next_cursor

    def stream_keyset(
        self,
        model: type[ModelT],
        *,
        cursor_field: str = "id",
        after: Any = None,
        batch_size: int = 1000,
        filters: Mapping[str, Any] | None = None,
        fields: Sequence[str] | None = None,
        ascending: bool = True,
        max_rows: int | None = None,
    ) -> Iterable[dict[str, Any]]:
        emitted = 0
        cursor = after
        while True:
            rows, cursor = self.page_after(
                model,
                cursor_field=cursor_field,
                after=cursor,
                limit=batch_size,
                filters=filters,
                fields=fields,
                ascending=ascending,
            )
            if not rows:
                break
            for row in rows:
                yield row
                emitted += 1
                if max_rows is not None and emitted >= max_rows:
                    return

    def update_rows(
        self,
        model: type[ModelT],
        *,
        values: Mapping[str, Any],
        filters: Mapping[str, Any] | None = None,
        limit: int | None = None,
    ) -> int:
        if not values:
            return 0
        rows = self.select(model, filters=filters, limit=limit)
        if not rows:
            return 0
        with self.get_session() as session:
            updated = 0
            for row in rows:
                attached = session.merge(row)
                for key, value in values.items():
                    if hasattr(attached, key):
                        setattr(attached, key, value)
                session.add(attached)
                updated += 1
            session.commit()
            return updated

    # Deferred indexes: indexes an app builds after a bulk insert, not during it. Kept live, a
    # random key (a name) turns appends into random page writes and the rate falls with the table
    # size. `indexes` maps a name to its column list and optional WHERE: {"ix_t_name": "(name)"}.
    def ensure_indexes(self, table: str, indexes: Mapping[str, str], *, retired: Sequence[str] = ()) -> None:
        """Build the indexes that are missing and drop the `retired` ones (older projects).
        `CREATE INDEX IF NOT EXISTS` never rebuilds one whose definition changed: rename it."""
        with self.engine.begin() as conn:
            for name in retired:
                conn.exec_driver_sql(f"DROP INDEX IF EXISTS {name}")
            for name, target in indexes.items():
                conn.exec_driver_sql(f"CREATE INDEX IF NOT EXISTS {name} ON {table} {target}")

    def drop_indexes(self, names: Iterable[str]) -> None:
        with self.engine.begin() as conn:
            for name in names:
                conn.exec_driver_sql(f"DROP INDEX IF EXISTS {name}")

    def defer_indexes(self, table: str, names: Iterable[str], incoming: int) -> bool:
        """Drop `names` when `incoming` rows at least double `table`: building them once at the
        end beats keeping them live. A small insert into a big table keeps them. True if dropped."""
        with self.engine.connect() as conn:
            rows = conn.exec_driver_sql(f"SELECT coalesce(max(rowid), 0) FROM {table}").scalar()
        if incoming < rows:
            return False
        self.drop_indexes(names)
        return True

    def indexes_ready(self, table: str, names: Iterable[str]) -> bool:
        """False while any of `names` is dropped or still building (an uncommitted CREATE INDEX
        is invisible to other connections). A query planned meanwhile may scan the whole table."""
        from sqlalchemy import inspect

        return set(names) <= {ix["name"] for ix in inspect(self.engine).get_indexes(table)}


class _ProjectSQLiteHandle(ProjectTablesDB):
    def _setup_path_error_message(self) -> str:
        return "No project is connected."

    def _session_error_message(self) -> str:
        return "No project is connected."


def resolve_project_store(source: Any) -> ProjectStore:
    """Resolve a project store from a runtime, workspace, project handle or bound session."""
    def _store_from_candidate(candidate: Any) -> ProjectStore | None:
        if candidate is None:
            return None
        if isinstance(candidate, ProjectStore):
            return candidate
        project_store = getattr(candidate, "project_store", None)
        if project_store is not None and project_store is not candidate:
            store = _store_from_candidate(project_store)
            if store is not None:
                return store
        project_db = getattr(candidate, "project_db", None)
        if project_db is not None and project_db is not candidate:
            store = _store_from_candidate(project_db)
            if store is not None:
                return store
        workspace = getattr(candidate, "workspace", None)
        if workspace is not None and workspace is not candidate:
            store = _store_from_candidate(workspace)
            if store is not None:
                return store
        return None

    store = _store_from_candidate(source)
    if store is not None:
        return store
    bind = getattr(source, "get_bind", None)
    if callable(bind):
        engine = bind()
        db_path = getattr(getattr(engine, "url", None), "database", None)
        if db_path:
            return ProjectStore.open_cached(db_path)
    raise ValueError("Could not resolve project store from source.")
