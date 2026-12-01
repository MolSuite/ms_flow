"""Payloads written from jobs: a task returns `Payload`s in its rows and the sink stores them (V2)."""
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

from benchmarks.refactor_optimization import workers
from ms_flow.core.database.project import ProjectStore
from ms_flow.engine import Engine, Flow, ProcessExecutor, ThreadExecutor, job, task
from ms_flow.payloads import Payload
from ms_flow.sinks import graph_sink, table_sink


def structure(n: int) -> bytes:
    return f"specimen {n}\n".encode() * (n % 7 + 1)


@pytest.fixture
def project(tmp_path):
    store = ProjectStore.open_at(tmp_path / "project.db")
    with closing(sqlite3.connect(store.db_path)) as conn, conn:  # the app's schema: ms_flow never sees it
        conn.execute("CREATE TABLE guests (id INTEGER PRIMARY KEY, n INT NOT NULL,"
                     " structure_payload_id INTEGER REFERENCES ms_payloads(id))")
        conn.execute("CREATE TABLE layouts (id INTEGER PRIMARY KEY, guest_id INT REFERENCES guests(id),"
                     " rank INT, layout_payload_id INTEGER REFERENCES ms_payloads(id))")
    yield store
    store.dispose()


def rows(project, sql):
    with closing(sqlite3.connect(project.db_path)) as conn:
        return conn.execute(sql).fetchall()


def run(project, job, params=None, status="completed"):
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        job_id = Flow(engine, project).submit(job, params, executor="thread")
        ended = engine.wait(job_id, 60)
        assert ended.status == status, ended.error
        return ended


def assert_clean(project, referenced):
    """Every payload is referenced once, and every volume ends where its last payload does: nothing half."""
    assert rows(project, "SELECT COUNT(*) FROM ms_payloads") == [(referenced,)]
    ends = rows(project, f"SELECT v.id, COALESCE(MAX(p.\"offset\" + 16 + p.length), 32) FROM ms_volumes v"
                         " LEFT JOIN ms_payloads p ON p.volume_id = v.id GROUP BY v.id")
    assert {project.payloads.path(vid).stat().st_size for vid, _ in ends} and all(
        project.payloads.path(vid).stat().st_size == end for vid, end in ends)
    assert sorted(path.name for path in project.payloads.directory.iterdir()) == sorted(
        project.payloads.path(vid).name for vid, _ in ends)


@task()
def guest(n: int) -> dict:
    return {"n": n, "structure_payload_id": Payload(structure(n), kind="csv", series="guests")}


@job(task=guest, output=table_sink("guests", columns=("n", "structure_payload_id")))
def guests(params, project):
    yield from range(params["n"])


@task()
def coupled(n: int) -> dict:
    return {"guests": {"$ref": "l", "n": n, "structure_payload_id": Payload(structure(n), series="guests")},
            "layouts": [{"guest_ref": "l", "rank": rank, "layout_payload_id": Payload(structure(n + rank), series="layouts")}
                      for rank in range(2)]}


@job(task=coupled, output=graph_sink(
    nodes=({"name": "guests", "table": "guests", "columns": ("n", "structure_payload_id")},
           {"name": "layouts", "table": "layouts", "columns": ("guest_id", "rank", "layout_payload_id")}),
    relations=({"source_node": "layouts", "source_ref_field": "guest_ref", "target_node": "guests",
                "fk_field": "guest_id"},)))
def coupling(params, project):
    yield from range(params["n"])


def test_a_table_sink_stores_the_payloads_of_its_rows_and_keeps_their_ids(project):
    run(project, guests, {"n": 40})
    stored = rows(project, "SELECT n, structure_payload_id FROM guests")
    assert len(stored) == 40 and len({pid for _, pid in stored}) == 40
    assert rows(project, "SELECT COUNT(*), MIN(kind), MAX(kind) FROM ms_payloads") == [(40, "csv", "csv")]
    got = project.payloads.get_many([pid for _, pid in stored])
    assert all(got[pid] == structure(n) for n, pid in stored)


def test_a_graph_sink_stores_the_payloads_of_every_node(project):
    run(project, coupling, {"n": 20})
    layouts = rows(project, "SELECT l.n, p.rank, l.structure_payload_id, p.layout_payload_id"
                          " FROM layouts p JOIN guests l ON l.id = p.guest_id")
    assert len(layouts) == 40 and rows(project, "SELECT COUNT(*) FROM ms_payloads") == [(60,)]
    for n, rank, guest_pid, layout_pid in layouts:
        assert project.payloads.get(guest_pid) == structure(n)
        assert project.payloads.get(layout_pid) == structure(n + rank)
    series = rows(project, "SELECT v.series, COUNT(*) FROM ms_payloads p JOIN ms_volumes v ON v.id = p.volume_id"
                           " GROUP BY v.series ORDER BY v.series")
    assert series == [("guests", 20), ("layouts", 40)]


@task()
def as_is(n: int) -> dict:
    same = Payload(structure(n), kind="csv", series="guests")  # the input already is the current form
    return {"n": n, "original_payload_id": same, "structure_payload_id": same}


@job(task=as_is, output=table_sink("forms", columns=("n", "original_payload_id", "structure_payload_id")))
def forms(params, project):
    yield from range(params["n"])


def test_one_payload_in_two_columns_is_stored_once(project):
    with closing(sqlite3.connect(project.db_path)) as conn, conn:
        conn.execute("CREATE TABLE forms (id INTEGER PRIMARY KEY, n INT, original_payload_id INTEGER"
                     " REFERENCES ms_payloads(id), structure_payload_id INTEGER REFERENCES ms_payloads(id))")
    run(project, forms, {"n": 5})
    assert all(a == b for a, b in rows(project, "SELECT original_payload_id, structure_payload_id FROM forms"))
    assert rows(project, "SELECT COUNT(*) FROM ms_payloads") == [(5,)]


@job(task=task()(workers.structure), output=table_sink("guests", columns=("n", "structure_payload_id")))
def anywhere(params, project):
    yield from range(params["n"])


def _executor(name, tmp_path):
    if name == "process":
        return ProcessExecutor(2)
    if name == "thread":
        return ThreadExecutor(2)
    if name == "ray":
        pytest.importorskip("ray")
        from ms_flow.engine import RayExecutor
        return RayExecutor(num_cpus=2, shared=False)
    from ms_flow.remote import RemoteExecutor
    root = Path(__file__).resolve().parents[1]
    return RemoteExecutor(workdir=str(tmp_path / "far"), python=sys.executable, shared=False,
                          setup=f"export PYTHONPATH={root}:{root / 'src'}", poll_s=0.2, part_seconds=0.1)


@pytest.mark.slow
def test_every_executor_leaves_the_same_rows_and_bytes(tmp_path):
    seen = {}
    for name in ("process", "thread", "ray", "remote"):
        project = ProjectStore.open_at(tmp_path / name / "project.db")
        with closing(sqlite3.connect(project.db_path)) as conn, conn:
            conn.execute("CREATE TABLE guests (id INTEGER PRIMARY KEY, n INT NOT NULL,"
                         " structure_payload_id INTEGER REFERENCES ms_payloads(id))")
        with Engine(cpus=2, mem_mb=0) as engine:
            engine.register(name, _executor(name, tmp_path / name))
            job_id = Flow(engine, project).submit(anywhere, {"n": 30}, executor=name)
            assert engine.wait(job_id, 180).status == "completed", name
        stored = rows(project, "SELECT n, structure_payload_id FROM guests ORDER BY n")
        got = project.payloads.get_many([pid for _, pid in stored])
        seen[name] = [(n, got[pid]) for n, pid in stored]
        assert rows(project, "SELECT COUNT(*) FROM ms_payloads") == [(30,)], name
        project.dispose()
    assert seen["process"] == [(n, workers.structure(n)["structure_payload_id"].data) for n in range(30)]
    assert seen["thread"] == seen["ray"] == seen["remote"] == seen["process"]


@task()
def fails_on_fives(n: int) -> dict:
    if n % 5 == 0:
        raise RuntimeError("no structure")
    return guest(n)


@job(task=fails_on_fives, output=table_sink("guests", columns=("n", "structure_payload_id")))
def some_fail(params, project):
    yield from range(params["n"])


def test_a_task_that_fails_leaves_nothing(project):  # F1
    ended = run(project, some_fail, {"n": 20}, status="completed_with_errors")
    assert ended.chunks_failed == 4
    assert sorted(n for (n,) in rows(project, "SELECT n FROM guests")) == [n for n in range(20) if n % 5]
    assert_clean(project, 16)


@task()
def no_number_on_fives(n: int) -> dict:
    return {**guest(n), "n": None if n % 5 == 0 else n}


@job(task=no_number_on_fives, output=table_sink("guests", columns=("n", "structure_payload_id")))
def some_rejected(params, project):
    yield from range(params["n"])


def test_a_write_that_fails_leaves_the_volume_as_it_was_and_no_rows(project):  # F2
    ended = run(project, some_rejected, {"n": 20}, status="completed_with_errors")
    assert ended.chunks_failed == 4 and "NOT NULL" in ended.error
    assert_clean(project, 16)

    before = {path.name: path.stat().st_size for path in project.payloads.directory.iterdir()}
    bad = {"guests": {"$ref": "l", "n": 1, "structure_payload_id": Payload(b"x" * 1000, series="guests")},
           "layouts": {"guest_id": 999_999, "rank": 0, "layout_payload_id": Payload(b"y" * 1000, series="layouts")}}
    with pytest.raises(Exception, match="FOREIGN KEY"):  # the second node fails after the first one is in
        project.persist_output_spec(coupling.__job__["output"], bad)
    assert {path.name: path.stat().st_size for path in project.payloads.directory.iterdir()} == before
    assert_clean(project, 16)  # and the "layouts" volume made for this write is gone


def test_the_bytes_are_synced_before_their_rows_commit(project, monkeypatch):  # F6: the order I1 needs
    from sqlalchemy import event

    from ms_flow import payloads

    _ = project.payloads  # initialize optional storage tables before tracing data commits
    log = []
    sync, sync_dir = payloads._datasync, payloads._fsync_dir
    monkeypatch.setattr(payloads, "_datasync", lambda fd: (log.append("sync"), sync(fd)))
    monkeypatch.setattr(payloads, "_fsync_dir", lambda path: (log.append("dir"), sync_dir(path)))
    event.listen(project.engine, "commit", lambda conn: log.append("commit"))
    run(project, coupling, {"n": 30})

    groups = "".join(entry[0] for entry in log).split("c")  # each commit and what came before it
    assert log[-1] == "commit" and groups[-1] == ""
    assert all(group.startswith("ss") for group in groups[:-1])  # the guests and the layouts volume
    assert groups[0] == "ssd"  # their files were new: the directory too
    assert rows(project, "SELECT COUNT(*) FROM layouts") == [(60,)]


_FULL_DISK = """
import json, resource, signal, sys
sys.path[:0] = sys.argv[2].split(":")
from ms_flow.core.database.project import ProjectStore
import test_payloads_jobs as here

signal.signal(signal.SIGXFSZ, signal.SIG_IGN)  # a write past the limit fails with EFBIG instead of a kill
resource.setrlimit(resource.RLIMIT_FSIZE, (1 << 20, resource.RLIM_INFINITY))
project = ProjectStore.open_at(sys.argv[1])
ended = here.run(project, here.big, {"n": 40}, status="completed_with_errors")
print(json.dumps({"failed": ended.chunks_failed, "error": ended.error}))
"""


@task()
def big_guest(n: int) -> dict:
    return {"n": n, "structure_payload_id": Payload(bytes([n]) * 100_000, series="guests", codec="none")}  # fills the disk


@job(task=big_guest, output=table_sink("guests", columns=("n", "structure_payload_id")))
def big(params, project):
    yield from range(params["n"])


def test_a_full_disk_fails_the_elements_clearly_and_leaves_nothing_half(project):  # F7
    import json
    import os
    import subprocess

    path = os.pathsep.join([str(Path(__file__).parent), *sys.path])
    out = subprocess.run([sys.executable, "-c", _FULL_DISK, str(project.db_path), path], capture_output=True,
                         text=True, timeout=120)
    assert out.returncode == 0, out.stderr
    ended = json.loads(out.stdout.splitlines()[-1])
    written = rows(project, "SELECT COUNT(*) FROM guests")[0][0]
    assert 0 < written < 40 and ended["failed"] == 40 - written  # a 1 MB file fits ten of them
    assert "cannot write payloads to" in ended["error"] and "File too large" in ended["error"]
    assert_clean(project, written)
    assert all(project.payloads.get(pid) == bytes([n]) * 100_000
               for n, pid in rows(project, "SELECT n, structure_payload_id FROM guests"))


@task()
def slow_guest(n: int) -> dict:
    import time

    time.sleep(0.05)  # results in many groups, and the 4th past the journal's first write (every 50 ms)
    return guest(n)


@job(task=slow_guest, output=table_sink("guests", columns=("n", "structure_payload_id")))
def resumable(params, project):
    """Skips the guests already stored: the idempotency an app owes a job that may run again (F5)."""
    with closing(sqlite3.connect(project.db_path)) as conn:
        done = {n for (n,) in conn.execute("SELECT n FROM guests")}
    yield from (n for n in range(params["n"]) if n not in done)


_KILLED = """
import sys
sys.path[:0] = sys.argv[3].split(":")
from ms_flow.core.database.project import ProjectStore
from ms_flow.engine import Engine, Flow, ThreadExecutor
import test_payloads_jobs as here

project = ProjectStore.open_at(sys.argv[1])
with Engine(cpus=2, mem_mb=0) as engine:
    engine.attach("project", sys.argv[2])
    engine.register("thread", ThreadExecutor(2))
    engine.wait(Flow(engine, project).submit(here.resumable, {"n": 60}, executor="thread", journal="project",
                                             key="cut"), 60)
print("never killed")
"""


@pytest.mark.parametrize("point", ["appended", "synced", "committed"])
def test_a_writer_killed_anywhere_opens_clean_and_resumes_to_one_payload_per_row(project, tmp_path, point):  # F3-F5
    import os
    import subprocess

    journal = tmp_path / "executor.db"
    path = os.pathsep.join([str(Path(__file__).parent), *sys.path])
    out = subprocess.run([sys.executable, "-c", _KILLED, str(project.db_path), str(journal), path],
                         env={**os.environ, "MSFLOW_PAYLOADS_FAULT": f"{point}:4"}, capture_output=True, text=True,
                         timeout=120)
    assert out.returncode == 137, out.stdout + out.stderr

    committed = rows(project, "SELECT COUNT(*) FROM guests")[0][0]
    assert 0 < committed < 60
    assert_clean(project, committed)  # the uncommitted tail of the killed writer is cut on open

    with Engine(cpus=2, mem_mb=0) as engine:
        engine.attach("project", journal)
        engine.register("thread", ThreadExecutor(2))
        again = engine.wait(Flow(engine, project).resume("cut", journal="project"), 60)
        assert again.status == "completed", again.error
    assert rows(project, "SELECT COUNT(*), COUNT(DISTINCT n) FROM guests") == [(60, 60)]
    assert_clean(project, 60)
    got = project.payloads.get_many([pid for _, pid in rows(project, "SELECT n, structure_payload_id FROM guests")])
    assert sorted(got.values()) == sorted(structure(n) for n in range(60))
