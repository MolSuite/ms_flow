import gc
import weakref

from ms_flow.table_reads import PageCache, read, readers


class Db:
    pass


def test_a_read_goes_through_the_projects_runtime_when_there_is_one():
    db = Db()
    assert read(db, lambda workspace, n: (workspace.project_db, n), 3) == (db, 3)

    class Runtime:
        def read(self, fn, *args):
            return "runtime", fn(None, *args)

    runtime = Runtime()
    readers[db] = weakref.WeakMethod(runtime.read)
    assert read(db, lambda workspace, n: n, 3) == ("runtime", 3)
    del runtime
    gc.collect()
    assert read(db, lambda workspace: workspace.project_db) is db  # the runtime is gone: read here


def test_one_index_per_refresh_and_none_without_a_token():
    cache, project, built = PageCache(), Db(), []
    index = lambda token, key="k": cache.index(project, token, key, lambda: built.append((token, key)) or len(built))
    assert index(1) == index(1) == 1
    assert index(2) == 2 and index(1, "other") == 3 and index(1) == 1
    assert index(None) == 4 and index(None) == 5
    for token in range(10, 18):  # eight are held
        index(token)
    assert index(1) == len(built)  # built again


def test_progress_is_there_only_while_it_scans():
    cache, found = PageCache(), []
    with cache.scan("t", lambda ids: ("index", ids)) as report:
        assert cache.progress("t") is None
        report(5, 10, lambda: found.append(1) or [7])
        done, total, rows = cache.progress("t")
        assert (done, total, found) == (5, 10, [])  # nothing built until asked
        assert rows() == ("index", [7])
    assert cache.progress("t") is None
