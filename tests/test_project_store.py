from __future__ import annotations

from pathlib import Path
from typing import Optional

from sqlalchemy import JSON
from sqlmodel import Field, SQLModel

from ms_flow.core.database import ProjectStore
from ms_flow.core.database.project_records import ProjectCommitKey, ProjectGraphInsertRequest


def test_database_layer_does_not_import_data_backends():
    database_dir = Path(__file__).resolve().parents[1] / "src" / "ms_flow" / "core" / "database"
    offenders = [
        path.relative_to(database_dir)
        for path in database_dir.rglob("*.py")
        if "core.data.backends" in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


def test_project_store_is_public_api_not_backend_subclass():
    assert [base.__name__ for base in ProjectStore.__bases__] == ["object"]


class _TestSpecimen(SQLModel, table=True):
    __tablename__ = "test_project_store_specimens"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str
    selected: bool = False
    score: float = 0.0


class _GraphParent(SQLModel, table=True):
    __tablename__ = "test_project_store_graph_parents"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str


class _GraphChild(SQLModel, table=True):
    __tablename__ = "test_project_store_graph_children"

    id: Optional[int] = Field(default=None, primary_key=True)
    parent_id: int
    name: str
    extra: Optional[dict] = Field(default=None, sa_type=JSON)


def test_project_store_crud_and_filters(tmp_path):
    project_dir = tmp_path / "project_store_case"
    project_db = ProjectStore()
    project_db.connect(project_dir)
    store = ProjectStore(project_db)

    first = store.insert(_TestSpecimen(name="spc-a", selected=True, score=1.5))
    assert first.id is not None

    store.insert_batch(
        [
            _TestSpecimen(name="spc-b", selected=False, score=2.5),
            _TestSpecimen(name="spc-c", selected=False, score=3.5),
        ]
    )

    all_rows = store.select(_TestSpecimen, order=("id",))
    assert [row.name for row in all_rows] == ["spc-a", "spc-b", "spc-c"]
    assert store.count(_TestSpecimen) == 3

    selected_rows = store.select(_TestSpecimen, filters={"selected": True})
    assert len(selected_rows) == 1
    assert selected_rows[0].name == "spc-a"

    first_high_score = store.first(_TestSpecimen, filters={"score__gt": 2.0}, order=("score",))
    assert first_high_score is not None
    assert first_high_score.name == "spc-b"

    deleted = store.delete(_TestSpecimen, filters={"selected": False})
    assert deleted == 2
    assert store.count(_TestSpecimen) == 1


def test_project_store_high_level_filters_rows_and_keyset(tmp_path):
    project_dir = tmp_path / "project_store_high_level"
    project_db = ProjectStore()
    project_db.connect(project_dir)
    store = ProjectStore(project_db)

    store.insert_batch(
        [
            _TestSpecimen(name="spc-a", selected=True, score=1.0),
            _TestSpecimen(name="spc-b", selected=True, score=3.0),
            _TestSpecimen(name="spc-c", selected=False, score=2.0),
            _TestSpecimen(name="spc-d", selected=True, score=4.0),
        ]
    )

    top_selected = store.select_rows(
        _TestSpecimen,
        fields=("id", "name", "score"),
        filters={"selected": True, "score__gt": 1.5},
        order=("-score",),
        limit=2,
    )
    assert [row["name"] for row in top_selected] == ["spc-d", "spc-b"]
    assert all("selected" not in row for row in top_selected)

    streamed = list(
        store.stream_rows(
            _TestSpecimen,
            fields=("id", "name"),
            filters={"selected": True},
            order=("id",),
            yield_per=2,
        )
    )
    assert [row["name"] for row in streamed] == ["spc-a", "spc-b", "spc-d"]

    page1, cursor = store.page_after(
        _TestSpecimen,
        cursor_field="id",
        after=None,
        limit=2,
    )
    assert len(page1) == 2
    assert cursor is not None

    page2, cursor2 = store.page_after(
        _TestSpecimen,
        cursor_field="id",
        after=cursor,
        limit=10,
    )
    assert len(page2) >= 1
    assert cursor2 is not None

    keyset_rows = list(
        store.stream_keyset(
            _TestSpecimen,
            cursor_field="id",
            batch_size=2,
            fields=("id", "name"),
        )
    )
    assert [row["name"] for row in keyset_rows] == ["spc-a", "spc-b", "spc-c", "spc-d"]

    updated = store.update_rows(
        _TestSpecimen,
        filters={"name__in": ["spc-a", "spc-c"]},
        values={"selected": False},
    )
    assert updated == 2
    assert store.count(_TestSpecimen, filters={"selected": True}) == 2


def test_project_store_ops_caches_graph_model_resolution(tmp_path, monkeypatch):
    project_dir = tmp_path / "project_store_graph_cache"
    project_db = ProjectStore()
    project_db.connect(project_dir)
    store = project_db

    SQLModel.metadata.create_all(project_db.engine, tables=[_GraphParent.__table__, _GraphChild.__table__])

    model_calls = {"count": 0}
    original_resolve_model = store._ops._resolve_model

    def _counting_resolve_model(model_path: str):
        model_calls["count"] += 1
        return original_resolve_model(model_path)

    monkeypatch.setattr(store._ops, "_resolve_model", _counting_resolve_model)

    graph_meta = {
        "graph": {
            "nodes": [
                {
                    "name": "parents",
                    "table": _GraphParent.__tablename__,
                    "model_path": "test_project_store:_GraphParent",
                    "columns": ["name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
                {
                    "name": "children",
                    "table": _GraphChild.__tablename__,
                    "model_path": "test_project_store:_GraphChild",
                    "columns": ["parent_id", "name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
            ],
            "relations": [
                {
                    "source_node": "children",
                    "source_ref_field": "parent_ref",
                    "target_node": "parents",
                    "fk_field": "parent_id",
                    "target_ref_field": "$ref",
                }
            ],
        }
    }

    result1 = store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p1", "name": "parent-1"}],
                "children": [{"$ref": "c1", "parent_ref": "p1", "name": "child-1"}],
            },
            commit_key=ProjectCommitKey(sink_key="sink-graph", commit_key="commit-1"),
        )
    )
    result2 = store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p2", "name": "parent-2"}],
                "children": [{"$ref": "c2", "parent_ref": "p2", "name": "child-2"}],
            },
            commit_key=ProjectCommitKey(sink_key="sink-graph", commit_key="commit-2"),
        )
    )

    assert result1.rows_written == 2
    assert result2.rows_written == 2
    assert model_calls["count"] == 2


def test_insert_graph_leaf_skips_returning_but_resolves_fk(tmp_path, monkeypatch):
    """A leaf/source node takes the executemany path (no RETURNING); a FK-target
    node keeps RETURNING so the child still resolves its FK to the real parent id.
    Guards the leaf-skip optimization in insert_graph.
    """
    project_dir = tmp_path / "project_store_graph_leaf"
    store = ProjectStore()
    store.connect(project_dir)
    SQLModel.metadata.create_all(store.engine, tables=[_GraphParent.__table__, _GraphChild.__table__])

    graph_meta = {
        "graph": {
            "nodes": [
                {
                    "name": "parents",
                    "table": _GraphParent.__tablename__,
                    "model_path": "test_project_store:_GraphParent",
                    "columns": ["name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
                {
                    "name": "children",
                    "table": _GraphChild.__tablename__,
                    "model_path": "test_project_store:_GraphChild",
                    "columns": ["parent_id", "name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
            ],
            "relations": [
                {
                    "source_node": "children",
                    "source_ref_field": "parent_ref",
                    "target_node": "parents",
                    "fk_field": "parent_id",
                    "target_ref_field": "$ref",
                }
            ],
        }
    }
    result = store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p1", "name": "parent-1"}],
                "children": [
                    {"$ref": "c1", "parent_ref": "p1", "name": "child-1"},
                    {"$ref": "c2", "parent_ref": "p1", "name": "child-2"},
                ],
            },
        )
    )
    assert result.rows_written == 3

    # A chunk with no children leaves the parent a leaf too: no RETURNING path at all.
    monkeypatch.setattr(type(store._ops), "_normalize_write_rows",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("RETURNING path taken")))
    alone = store.insert_graph(request=ProjectGraphInsertRequest(
        graph_meta=graph_meta, payload={"parents": [{"$ref": "p2", "name": "parent-2"}], "children": []}))
    assert alone.rows_written == 1
    monkeypatch.undo()

    with store.get_session() as session:
        conn = session.connection()
        parent_id = conn.exec_driver_sql(
            f"SELECT id FROM {_GraphParent.__tablename__} WHERE name = 'parent-1'"
        ).fetchone()[0]
        child_parent_ids = [
            row[0]
            for row in conn.exec_driver_sql(
                f"SELECT parent_id FROM {_GraphChild.__tablename__} ORDER BY name"
            ).fetchall()
        ]
    store.disconnect()

    # Both children (leaf executemany path) resolved their FK to the parent's
    # real RETURNING-captured id.
    assert child_parent_ids == [parent_id, parent_id]


def test_insert_graph_leaf_serializes_json_columns(tmp_path):
    """A leaf node with a JSON column must serialize dict/list values on the
    executemany path, matching Core's typed insert. Regression for the leaf-skip
    optimization binding a raw dict -> "type 'dict' is not supported".
    """
    project_dir = tmp_path / "project_store_graph_leaf_json"
    store = ProjectStore()
    store.connect(project_dir)
    SQLModel.metadata.create_all(store.engine, tables=[_GraphParent.__table__, _GraphChild.__table__])

    graph_meta = {
        "graph": {
            "nodes": [
                {"name": "parents", "table": _GraphParent.__tablename__,
                 "model_path": "test_project_store:_GraphParent", "columns": ["name"],
                 "pk_field": "id", "ref_field": "$ref"},
                {"name": "children", "table": _GraphChild.__tablename__,
                 "model_path": "test_project_store:_GraphChild",
                 "columns": ["parent_id", "name", "extra"], "pk_field": "id", "ref_field": "$ref"},
            ],
            "relations": [
                {"source_node": "children", "source_ref_field": "parent_ref",
                 "target_node": "parents", "fk_field": "parent_id", "target_ref_field": "$ref"}
            ],
        }
    }
    store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p1", "name": "parent-1"}],
                "children": [
                    {"$ref": "c1", "parent_ref": "p1", "name": "with-dict",
                     "extra": {"component_class": "guest", "selector": "JXM:A:1"}},
                    {"$ref": "c2", "parent_ref": "p1", "name": "with-none", "extra": None},
                ],
            },
        )
    )

    with store.get_session() as session:
        conn = session.connection()
        rows = conn.exec_driver_sql(
            f"SELECT name, extra FROM {_GraphChild.__tablename__} ORDER BY name"
        ).fetchall()
    store.disconnect()

    by_name = {name: extra for name, extra in rows}
    # dict was serialized to JSON text (not bound raw); None -> JSON 'null', exactly
    # what Core's JSON bind processor does (so the leaf path matches the RETURNING
    # path and reads back as None via the ORM json result processor).
    assert by_name["with-dict"] == '{"component_class": "guest", "selector": "JXM:A:1"}'
    assert by_name["with-none"] == "null"


def test_project_store_ops_caches_graph_table_reflection(tmp_path, monkeypatch):
    project_dir = tmp_path / "project_store_graph_table_cache"
    project_db = ProjectStore()
    project_db.connect(project_dir)
    store = project_db

    SQLModel.metadata.create_all(project_db.engine, tables=[_GraphParent.__table__, _GraphChild.__table__])

    table_calls = {"count": 0}
    original_resolve_table = store._ops._resolve_graph_table

    def _counting_resolve_table(conn, node, model):
        table_calls["count"] += 1
        return original_resolve_table(conn, node, model)

    monkeypatch.setattr(store._ops, "_resolve_graph_table", _counting_resolve_table)

    graph_meta = {
        "graph": {
            "nodes": [
                {
                    "name": "parents",
                    "table": _GraphParent.__tablename__,
                    "columns": ["name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
                {
                    "name": "children",
                    "table": _GraphChild.__tablename__,
                    "columns": ["parent_id", "name"],
                    "pk_field": "id",
                    "ref_field": "$ref",
                },
            ],
            "relations": [
                {
                    "source_node": "children",
                    "source_ref_field": "parent_ref",
                    "target_node": "parents",
                    "fk_field": "parent_id",
                    "target_ref_field": "$ref",
                }
            ],
        }
    }

    result1 = store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p1", "name": "parent-1"}],
                "children": [{"$ref": "c1", "parent_ref": "p1", "name": "child-1"}],
            },
            commit_key=ProjectCommitKey(sink_key="sink-graph", commit_key="commit-1"),
        )
    )
    result2 = store.insert_graph(
        request=ProjectGraphInsertRequest(
            graph_meta=graph_meta,
            payload={
                "parents": [{"$ref": "p2", "name": "parent-2"}],
                "children": [{"$ref": "c2", "parent_ref": "p2", "name": "child-2"}],
            },
            commit_key=ProjectCommitKey(sink_key="sink-graph", commit_key="commit-2"),
        )
    )

    assert result1.rows_written == 2
    assert result2.rows_written == 2
    assert table_calls["count"] == 2


def test_deferred_indexes_drop_for_a_big_insert_and_come_back(tmp_path):
    store = ProjectStore()
    store.connect(tmp_path / "project")
    table = _TestSpecimen.__tablename__
    indexes = {"ix_t_name": "(name)", "ix_t_selected": "(id) WHERE selected=1"}
    store.ensure_indexes(table, indexes)
    assert store.indexes_ready(table, indexes)
    store.insert_batch([_TestSpecimen(name=f"m{i}") for i in range(10)])

    assert not store.defer_indexes(table, indexes, incoming=9)  # small insert into a bigger table
    assert store.indexes_ready(table, indexes)
    assert store.defer_indexes(table, indexes, incoming=10)
    assert not store.indexes_ready(table, indexes)

    store.ensure_indexes(table, {"ix_t_name": "(name)"}, retired=("ix_t_selected",))
    assert store.indexes_ready(table, ["ix_t_name"]) and not store.indexes_ready(table, ["ix_t_selected"])
    store.dispose()


def test_change_stamp_moves_with_every_commit_of_anyone(tmp_path):
    store, other = (ProjectStore.open_at(tmp_path, tables=[_TestSpecimen]) for _ in range(2))

    def write(to):
        with to.get_session() as session:
            session.add(_TestSpecimen(name="a"))
            session.commit()

    seen = [store.change_stamp()]
    assert store.change_stamp() == seen[0]  # a read changes nothing
    for writer in (store, other):
        write(writer)
        assert store.change_stamp() not in seen
        seen.append(store.change_stamp())
    with store.publish():
        assert store.change_stamp() is None
    store.reconnect()
    assert store.change_stamp() not in seen  # a new connection counts from the start
    store.dispose()
    other.dispose()


def test_open_readonly_reads_a_project_on_a_read_only_mount(tmp_path):
    """An HPC share mounted read-only: SQLite cannot create a WAL project's -shm file there."""
    import os
    import stat

    import pytest

    if os.geteuid() == 0:
        pytest.skip("root writes through read-only permissions")
    store = ProjectStore.open_at(tmp_path / "shared" / "project.db")
    with store.publish(), store.engine.connect() as conn:
        conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES ('note', 'kept')")
    store.dispose()
    folder = tmp_path / "shared"
    assert not list(folder.glob("*-wal"))  # checkpointed on close
    paths = [folder, *folder.iterdir()]
    for path in paths:
        path.chmod(path.stat().st_mode & ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))
    try:
        reader = ProjectStore.open_readonly(folder / "project.db")
        try:
            assert reader.project_metadata("note") == "kept"
        finally:
            reader.dispose()
    finally:
        for path in paths:
            path.chmod(path.stat().st_mode | stat.S_IWUSR)
