"""Logical record ranges in the project catalogue. Physical locations stay in IPC indexes."""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass
from operator import attrgetter

_MAX_ID = (1 << 63) - 1
_TABLE = "ms_strata_ranges"
_LOCAL_START = attrgetter("start")
_GLOBAL_START = attrgetter("first_id")


@dataclass(frozen=True, slots=True)
class RecordRange:
    scope: int
    start: int
    stop: int
    first_id: int


def reserve(project_db, scope: int, stop: int, *, block_size: int = 1, limit: int = _MAX_ID) -> int:
    """Cover local positions [0, stop), returning the reserved upper bound.

    Extend by at least one block when requested. Earlier ranges are immutable,
    including those of a cancelled import. The scope must be stable and never reused.
    """
    if scope <= 0 or not 0 < stop <= limit or block_size <= 0:
        raise ValueError("invalid logical record range")
    with project_db.engine.begin() as conn:
        conn.exec_driver_sql("BEGIN IMMEDIATE")
        conn.exec_driver_sql(
            f"CREATE TABLE IF NOT EXISTS {_TABLE} ("
            "first_id INTEGER PRIMARY KEY, scope INTEGER NOT NULL, start INTEGER NOT NULL, "
            "stop INTEGER NOT NULL CHECK(stop > start), UNIQUE(scope, start))"
        )
        local = conn.exec_driver_sql(
            f"SELECT stop FROM {_TABLE} WHERE scope=? ORDER BY start DESC LIMIT 1", (scope,),
        ).scalar()
        start = local if local is not None else 0
        if stop <= start:
            return start
        stop = min(limit, max(stop, start + block_size))
        previous = conn.exec_driver_sql(
            f"SELECT first_id + (stop - start - 1) FROM {_TABLE} ORDER BY first_id DESC LIMIT 1"
        ).scalar()
        first_id = (previous or 0) + 1
        if first_id + (stop - start - 1) > _MAX_ID:
            raise OverflowError("project record IDs exhausted")
        conn.exec_driver_sql(
            f"INSERT INTO {_TABLE}(first_id, scope, start, stop) VALUES(?,?,?,?)",
            (first_id, scope, start, stop),
        )
        return stop


def record_id(ranges: tuple[RecordRange, ...], local_id: int) -> int | None:
    """Resolve a local ID using a snapshot of that scope's ordered ranges."""
    index = bisect_right(ranges, local_id, key=_LOCAL_START) - 1
    if index < 0:
        return None
    item = ranges[index]
    if local_id >= item.stop:
        return None
    return item.first_id + (local_id - item.start)


class RecordRanges:
    """Read-only snapshot. Lookups never open a container or query SQLite."""

    def __init__(self, project_db) -> None:
        with project_db.engine.connect() as conn:
            exists = conn.exec_driver_sql(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (_TABLE,),
            ).first()
            rows = conn.exec_driver_sql(
                f"SELECT scope, start, stop, first_id FROM {_TABLE} ORDER BY first_id"
            ).all() if exists else ()
        self._by_id = tuple(RecordRange(*row) for row in rows)
        grouped = defaultdict(list)
        for item in self._by_id:  # Each scope's ranges were appended in local order.
            grouped[item.scope].append(item)
        self._by_scope = {scope: tuple(items) for scope, items in grouped.items()}

    def for_scope(self, scope: int | None) -> tuple[RecordRange, ...]:
        return self._by_scope.get(scope, ())

    def source(self, identifier: int) -> tuple[int, int] | None:
        index = bisect_right(self._by_id, identifier, key=_GLOBAL_START) - 1
        if index >= 0:
            item = self._by_id[index]
            local = item.start + (identifier - item.first_id)
            if local < item.stop:
                return item.scope, local
        return None
