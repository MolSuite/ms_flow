"""IdSet against Python sets, and the stores that use it."""
import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data.idset import IdSet, is_dense


def _random_ids(rng, sparse=False):
    hi = int(rng.integers(1, 5000)) * (1000 if sparse else 1)
    return rng.choice(hi, size=int(rng.integers(0, min(hi, 300))), replace=False)


@pytest.mark.parametrize("sparse", [False, True])
def test_matches_python_sets(sparse):
    rng = np.random.default_rng(7)
    for _ in range(200):
        a_ids, b_ids = _random_ids(rng, sparse), _random_ids(rng, sparse)
        a, b, pa_, pb = IdSet.from_ids(a_ids), IdSet.from_ids(b_ids), set(a_ids.tolist()), set(b_ids.tolist())
        assert a.ids().tolist() == sorted(pa_) and len(a) == len(pa_)
        assert (a | b).ids().tolist() == sorted(pa_ | pb)
        assert (a & b).ids().tolist() == sorted(pa_ & pb)
        assert (a - b).ids().tolist() == sorted(pa_ - pb)
        lo, hi = sorted(int(v) for v in rng.integers(0, 6000 * (1000 if sparse else 1), 2))
        inside = sorted(v for v in pa_ if lo <= v < hi)
        assert a.ids(lo, hi).tolist() == inside and a.count(lo, hi) == len(inside) and a.any(lo, hi) == bool(inside)
        probe = rng.integers(0, 6000, 50)
        assert a.contains(probe).tolist() == [int(v) in pa_ for v in probe]
        assert IdSet.from_table(a.to_table()) == a
        assert IdSet.from_table(pa.table({"id": a_ids})) == a


def test_from_mask_and_storage(tmp_path):
    s = IdSet.from_mask(np.array([1, 0, 1, 1], dtype=bool), base=13)
    assert s.ids().tolist() == [13, 15, 16]
    assert IdSet.read(s.write(tmp_path / "s.arrow")) == s
    with pytest.raises(ValueError):
        IdSet.from_ids([-1])
    assert is_dense(range(1000)) and not is_dense([0, 1 << 40])


def test_entity_sets_and_cuts_use_bitsets(tmp_path):
    from ms_flow import strata
    from ms_flow.core.data import exclusions
    from ms_flow.core.data.overlays import _entity_set_table

    db = _project(tmp_path)
    strata.write_entity_set(db, "picked", [5, 3, 9])
    assert "bits" in _entity_set_table(db, "picked").column_names
    strata.add_to_entity_set(db, "picked", IdSet.from_ids([1]))
    strata.remove_from_entity_set(db, "picked", [9])
    assert strata.read_entity_set(db, "picked").tolist() == [1, 3, 5]
    assert strata.read_entity_set_bits(db, "picked").ids().tolist() == [1, 3, 5]
    spread = [1 << 33, (1 << 33) + 1, 2 << 33]  # packed ids of two containers: sorted ids
    strata.write_entity_set(db, "spread", spread)
    assert "entity_id" in _entity_set_table(db, "spread").column_names
    assert strata.read_entity_set(db, "spread").tolist() == spread
    assert strata.list_entity_sets(db) == {"picked": 3, "spread": 3}

    cut = exclusions.exclude(db, {0: IdSet.from_ids(range(10, 20)), 1: [4]}, reason="r", metadata={"k": "v"})
    union = exclusions.active_exclusions(db)
    assert union.ids(0).count() == 10 and union.in_range(0, 15, 100).tolist() == list(range(15, 20))
    assert len(union) == 11
    exclusions.set_exclusion_active(db, cut, False)
    assert not len(exclusions.active_exclusions(db))


def _project(tmp_path):
    from ms_flow.core.database import ProjectStore

    db = ProjectStore()
    db.connect(tmp_path / "project")
    return db
