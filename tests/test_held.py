"""Columns held in RAM answer like a direct filter, whatever was written, and stay under the limit."""
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ms_flow.core.data import held
from ms_flow.core.data.held import HeldColumns, Ram
from ms_flow.strata import IdSet


@pytest.fixture
def ram(monkeypatch):
    fresh = Ram()
    monkeypatch.setattr(held, "ram", fresh)
    return fresh


class Readings:
    """A source of any app: station readings by id, in RAM here, with a log of what was written."""

    def __init__(self, rng, n):
        self.rng, self.rows, self.log, self.read = rng, {}, [], []
        self.write(range(0, 3 * n, 3))

    def write(self, ids):
        for i in ids:
            self.rows[int(i)] = (None if self.rng.random() < 0.1 else float(self.rng.normal()), f"s{self.rng.integers(5)}")
        self.log.append(list(ids))

    def remove(self, ids):
        for i in ids:
            self.rows.pop(int(i), None)
        self.log.append(list(ids))

    def load(self, columns, ids):
        self.read.append("all" if ids is None else len(ids))
        picked = np.array([i for i in self.rows if ids is None or ids.contains([i])[0]], np.int64)
        self.rng.shuffle(picked)
        for part in np.array_split(picked, 3):
            data = {"temp": pa.array([self.rows[i][0] for i in part], pa.float64()),
                    "site": pa.array([self.rows[i][1] for i in part], pa.string())}
            yield pa.table({"id": part, **{name: data[name] for name in columns}})

    def changed(self, version, _columns):
        return IdSet.from_ids(np.array(sorted({i for ids in self.log[version:] for i in ids}), np.int64))


def ask(source, columns, predicate, *, store=None, **kwargs):
    return store.ids("p", len(source.log), columns, predicate, load=source.load, changed=source.changed, **kwargs)


WARM = lambda t: pc.greater(t["temp"], 0.3)  # noqa: E731
WARM_AT_2 = lambda t: pc.and_(WARM(t), pc.equal(t["site"], "s2"))  # noqa: E731


def test_answers_follow_every_write(ram):
    rng = np.random.default_rng(3)
    source, store = Readings(rng, 3000), HeldColumns()
    for step in range(25):
        if step % 5 == 4:
            source.remove(rng.choice(list(source.rows), 40, replace=False))
        elif step:  # new ids, also in ranges not seen yet, and old ones written again
            source.write([*rng.integers(0, 9000, 30), *(step * held.SPAN + rng.integers(0, 50, 20))])
        warm = sorted(i for i, (t, _) in source.rows.items() if t is not None and t > 0.3)
        assert ask(source, ("temp",), WARM, store=store).ids().tolist() == warm
        if step > 10:
            both = [i for i in warm if source.rows[i][1] == "s2"]
            assert ask(source, ("temp", "site"), WARM_AT_2, store=store).ids().tolist() == both
    assert source.read.count("all") == 2  # each column once; then only what changed
    assert ram.used == sum(a.nbytes for c in store._sources["p"].columns.values() for a in c.values())


def test_the_limit_holds_over_columns_and_sources(ram):
    source, store = Readings(np.random.default_rng(4), 2000), HeldColumns()
    expected = ask(source, ("temp",), WARM, store=store)
    temp = ram.used
    ram.limit = temp + 10
    assert ask(source, ("temp", "site"), WARM_AT_2, store=store)
    assert ram.used <= ram.limit
    ram.limit = temp // 2  # larger than all there is: read each time, still answered
    fresh = HeldColumns()
    ram.keep(("other",), 1, lambda: None)
    assert ask(source, ("temp",), WARM, store=fresh) == expected == ask(source, ("temp",), WARM, store=fresh)
    assert not fresh.holds("p", ("temp",)) and ram.used <= ram.limit


def test_the_limit_is_set_by_hand_or_by_the_machine(monkeypatch):
    monkeypatch.delenv("MSFLOW_CACHE_MB", raising=False)
    ram = Ram()
    assert ram.limit == 512 << 20
    ram.share_of_machine(64 << 10)
    assert ram.limit == (64 << 30) // 10
    monkeypatch.setenv("MSFLOW_CACHE_MB", "100")
    ram = Ram()
    ram.share_of_machine(64 << 10)
    assert ram.limit == 100 << 20
