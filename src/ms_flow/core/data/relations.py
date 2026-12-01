"""Declared relations between delta collections, domain-free: a child collection's column holds
values of a parent's column. Deleting parent rows cascades, nulls or is refused per relation, all
in one publication. The app names collections and columns; nothing here knows what they mean.

A parent is only a name: a delta collection, or anything the app deletes itself (it passes the
deleted rows to `cascade_delete` and the live values to `orphans`)."""
from __future__ import annotations

from typing import Iterable, Mapping, NamedTuple, Sequence

import pyarrow as pa
import pyarrow.compute as pc

CASCADE, SET_NULL, RESTRICT = "cascade", "set_null", "restrict"


class Relation(NamedTuple):
    child: str
    column: str
    parent: str
    parent_column: str = "id"
    on_delete: str = CASCADE


class Restricted(RuntimeError):
    """A `restrict` relation still has child rows: nothing was deleted."""


def declare_relations(project_db, relations: Iterable[Relation | Sequence]) -> None:
    """Declare (or re-declare) relations; idempotent, for project open."""
    rows = [Relation(*r) for r in relations]
    for r in rows:
        if r.on_delete not in (CASCADE, SET_NULL, RESTRICT):
            raise ValueError(f"{r.child}.{r.column}: on_delete {r.on_delete!r}")
    if not rows:
        return
    with project_db.engine.begin() as conn:
        known = set(conn.exec_driver_sql(
            "SELECT child, child_column, parent, parent_column, on_delete FROM ms_relations").all())
        new = [tuple(r) for r in rows if tuple(r) not in known]
        if new:  # no write lock when nothing changed
            conn.exec_driver_sql(
                "INSERT INTO ms_relations (child, child_column, parent, parent_column, on_delete) VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(child, child_column, parent) DO UPDATE SET"
                " parent_column=excluded.parent_column, on_delete=excluded.on_delete", new)


def relations(project_db) -> list[Relation]:
    with project_db.engine.connect() as conn:
        return [Relation(*row) for row in conn.exec_driver_sql(
            "SELECT child, child_column, parent, parent_column, on_delete FROM ms_relations ORDER BY child, child_column").all()]


def cascade_delete(project_db, parent: str, deleted: Mapping[str, Sequence] | pa.Table, *,
                   only: Iterable[str] | None = None) -> dict[str, pa.Table]:
    """What the deletion of ``deleted`` rows of ``parent`` does to the collections related to it,
    transitively: child rows deleted (`cascade`), their column nulled (`set_null`) or `Restricted`
    raised. ``deleted`` needs the parent columns the relations name. ``only``: the child
    collections to touch (others are left alone). The parent rows themselves are the caller's.
    Returns the deleted rows per child collection; one publication (a raise leaves everything)."""
    from ms_flow.core.data.overlays import open_delta

    keep = None if only is None else set(only)
    declared = relations(project_db)
    removed: dict[str, list[pa.Table]] = {}
    pending = [(parent, deleted if isinstance(deleted, pa.Table) else pa.table(dict(deleted)))]
    with project_db.publish():
        while pending:
            name, gone = pending.pop()
            for rel in declared:
                if rel.parent != name or (keep is not None and rel.child not in keep) or rel.parent_column not in gone.column_names:
                    continue
                values = pc.unique(gone[rel.parent_column].drop_null()).to_pylist()
                child = open_delta(project_db, rel.child) if values else None
                hit = child.read_latest(filters={rel.column: values}) if child is not None else None
                if hit is None or not hit.num_rows:
                    continue
                if rel.on_delete == RESTRICT:
                    raise Restricted(f"{rel.child}.{rel.column}: {hit.num_rows} rows still refer to {name}")
                if rel.on_delete == SET_NULL:
                    at = hit.schema.get_field_index(rel.column)
                    child.upsert(hit.set_column(at, hit.schema.field(at), pa.nulls(hit.num_rows, hit.schema.field(at).type)))
                    continue
                child.delete(list(zip(*(hit[k].to_pylist() for k in child.key))))
                removed.setdefault(rel.child, []).append(hit)
                pending.append((rel.child, hit))  # inside the publication a re-read no longer sees them: cycles end
    return {name: pa.concat_tables(tables) for name, tables in removed.items()}


def orphans(project_db, parents: Mapping[str, Iterable] | None = None) -> dict[tuple[str, str], list]:
    """Child values no live parent row holds, per ``(child, column)``. A parent that is not a
    delta collection is checked only when ``parents`` gives its live values."""
    from ms_flow.core.data.overlays import open_delta

    given = {name: set(values) for name, values in (parents or {}).items()}
    found: dict[tuple[str, str], list] = {}
    for rel in relations(project_db):
        live = given.get(rel.parent)
        if live is None:
            owner = open_delta(project_db, rel.parent)
            if owner is None:
                continue
            live = set(owner.read_latest(columns=[rel.parent_column])[rel.parent_column].drop_null().to_pylist())
        child = open_delta(project_db, rel.child)
        if child is None:
            continue
        held = pc.unique(child.read_latest(columns=[rel.column])[rel.column].drop_null()).to_pylist()
        if missing := sorted(v for v in held if v not in live):
            found[(rel.child, rel.column)] = missing
    return found
