"""Pages near the top sort only the head of the order, and match the full order."""
import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data.plan import _TablePlan
from ms_flow.core.database.project import ProjectStore
from ms_flow.table import col


@pytest.mark.parametrize("by_id", [True, False])
def test_pages_match_the_full_order(tmp_path, by_id):
    rng = np.random.default_rng(0)
    n = 5000
    score = rng.integers(0, 40, n).astype(float)  # ties on the first key
    data = pa.table({"id": pa.array(np.arange(1, n + 1)), "score": pa.array(score, mask=score > 35),
                     "le": pa.array(rng.random(n))})

    def load(_db, _name, columns, ids=None):
        table = data if columns is None else data.select([c for c in data.column_names if c in columns])
        return table if ids is None else table.take(pa.array(np.asarray(ids) - 1))

    plan = _TablePlan(load, by_id=lambda _name: by_id, lookup=None)
    db = ProjectStore.open_at(tmp_path / "project.db")
    try:
        order = [(col("score"), "ascending"), (col("le"), "descending"), (col("id"), "ascending")]
        where = col("le") > 0.1
        offsets = (0, 50, 1000, 1024, 3000, 4400)
        pages = [plan.rows(db, "t", where=where, order=order, pk="id", offset=offset, limit=50, ids_only=True)
                 for offset in offsets]
        if by_id:  # only the head was sorted
            assert len(plan._ids(db, "t", where, order, 50)) == 1024
        full = plan.rows(db, "t", where=where, order=order, pk="id", ids_only=True)  # no limit: the whole order
        assert len(full) == int((data["le"].to_numpy() > 0.1).sum()) > 4450
        assert pages == [full[offset:offset + 50] for offset in offsets]
        if by_id:  # once the full order is kept, a page reads it
            assert len(plan._ids(db, "t", where, order, 50)) == len(full)
    finally:
        ProjectStore.clear_cached_stores()
