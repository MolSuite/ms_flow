from concurrent.futures import ThreadPoolExecutor

import pytest

from ms_flow.core.database import ProjectStore
from ms_flow.strata import RecordRanges, record_id, reserve


def test_ranges_are_stable_across_interleaved_extensions_and_reopen(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    assert RecordRanges(db).source(1) is None
    assert reserve(db, 1, 3) == 3
    assert reserve(db, 2, 2) == 2
    assert reserve(db, 1, 4, block_size=3) == 6
    assert reserve(db, 1, 2) == 6
    db.disconnect()
    db.connect(tmp_path)
    try:
        index = RecordRanges(db)
        ranges = index.for_scope(1)
        assert [record_id(ranges, n) for n in (-1, 0, 2, 3, 5, 6)] == [None, 1, 3, 6, 8, None]
        assert [index.source(n) for n in (0, 3, 4, 6, 9)] == [None, (1, 2), (2, 0), (1, 3), None]
    finally:
        db.disconnect()


def test_concurrent_reservations_and_overflow_roll_back(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    try:
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda scope: reserve(db, scope, 2), [1, 2, 3, 2, 4, 1, 4]))
        index = RecordRanges(db)
        assert {index.source(i) for i in range(1, 9)} == {(s, n) for s in range(1, 5) for n in range(2)}
        with pytest.raises(OverflowError):
            reserve(db, 5, (1 << 63) - 1)
        with pytest.raises(ValueError):
            reserve(db, 5, 20, limit=10)
        assert reserve(db, 5, 1, block_size=4, limit=2) == 2
        assert RecordRanges(db).source(9) == (5, 0)
    finally:
        db.disconnect()
