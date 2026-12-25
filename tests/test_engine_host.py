"""The engine in a process of its own (`Workspace(engine_host="process")`)."""
import os
import signal
import threading
import time
from pathlib import Path

import pytest

from ms_flow.engine import job, task
from ms_flow.sinks import file_sink


@task()
def where(element, params):
    time.sleep(params.get("nap", 0))
    return f"{element} {os.getpid()}\n"


@job(task=where, output=file_sink("out/where.txt", fmt="text", append=True))
def numbers(params, project):
    yield from range(params.get("n", 3))


class TwoArguments(Exception):
    """Pickles, and does not unpickle."""

    def __init__(self, what, where):
        super().__init__(f"{what} at {where}")


def _raises(_workspace):
    raise TwoArguments("broken", "home")


def _workspace(tmp_path, monkeypatch):
    from ms_flow.main import Workspace

    monkeypatch.setenv("MOLSUITE_HOME", str(tmp_path / "home"))  # the child reads the environment
    ms = Workspace(app_id="hosted", engine_host="process")
    ms.create_or_open_project(name="one", folder=tmp_path / "one", description="", activate=True)
    return ms


def _rows(tmp_path):
    return [line.split() for line in (tmp_path / "one" / "out" / "where.txt").read_text().splitlines()]


def test_the_engine_runs_in_a_child_and_calls_back(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)
    try:
        ended = threading.Event()
        seen = []
        job_id = ms.submit(numbers, {"n": 3}, executor="thread",
                           on_terminal=lambda snap: (seen.append(snap.status), ended.set()))
        assert ms.engine.wait(job_id, 60).status == "completed"
        assert ended.wait(10) and seen == ["completed"]
        child = ms.engine.process.pid
        assert child != os.getpid()
        assert sorted(int(n) for n, _ in _rows(tmp_path)) == [0, 1, 2]
        # what the app polls: the journal here, the live jobs there
        assert [job.status for job in ms.jobs()] == ["completed"]
        assert ms.get_project_activity()["jobs_active"] == 0
        assert ms.executors()[0]["state"] == "on"
    finally:
        ms.shutdown()
    assert not _alive(child)  # nothing is left behind


def test_a_child_that_dies_leaves_the_app_standing(tmp_path, monkeypatch):
    from ms_flow._api_impl.engine_host import EngineGone

    ms = _workspace(tmp_path, monkeypatch)
    try:
        job_id = ms.submit(numbers, {"n": 400, "nap": 0.2}, executor="thread")
        key = ms.engine.status(job_id).key
        first = ms.engine.process.pid
        threading.Timer(0.5, os.kill, (first, signal.SIGKILL)).start()
        with pytest.raises(EngineGone):
            ms.engine.wait(job_id, 60)
        assert _until(lambda: ms._engine is None)
        assert ms.jobs()[0].status == "running"  # it died young: none starts until the next use
        # the next use starts another engine, and the job continues where it was
        assert ms.engine.wait(ms.resume(key), 60).status == "completed"
        assert ms.engine.process.pid != first
        assert sorted({int(n) for n, _ in _rows(tmp_path)}) == list(range(400))
    finally:
        ms.shutdown()


def test_a_child_that_dies_is_replaced_and_its_jobs_read_interrupted(tmp_path, monkeypatch):
    from ms_flow.main import Workspace

    monkeypatch.setattr(Workspace, "_restart_after", 0)
    ms = _workspace(tmp_path, monkeypatch)
    try:
        job_id = ms.submit(numbers, {"n": 400, "nap": 0.2}, executor="thread")
        key = ms.engine.status(job_id).key
        first = ms.engine.process.pid
        os.kill(first, signal.SIGKILL)  # the job is on record since `submit` returned
        # with no use of the engine, another starts and the app reads the job as interrupted
        assert _until(lambda: [job.status for job in ms.jobs()] == ["interrupted"], 30)
        # The child can commit the interruption before its open reply publishes the proxy.
        assert _until(lambda: ms._engine is not None and ms._engine.process.pid != first)
        assert ms.engine.wait(ms.resume(key), 60).status == "completed"
        assert sorted({int(n) for n, _ in _rows(tmp_path)}) == list(range(400))
    finally:
        ms.shutdown()


def test_the_engines_process_starts_when_a_project_opens(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)  # no job submitted
    try:
        assert _until(lambda: ms._engine is not None and ms._flow)  # the project is open there
        child = ms._engine.process.pid
        assert ms.engine.process.pid == child  # the first use takes it, it does not start another
        ms.create_or_open_project(name="two", folder=tmp_path / "two", description="", activate=True)
        assert ms.engine.wait(ms.submit(numbers, {}, executor="thread"), 60).status == "completed"
        assert ms.engine.process.pid == child
        assert (tmp_path / "two" / "out" / "where.txt").exists()
    finally:
        ms.shutdown()
    assert not _alive(child)


def test_a_shutdown_while_the_engines_process_starts_leaves_none_behind(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)
    ms.shutdown()  # right after the project opened: its process may still be starting
    assert ms._engine is None


def test_an_error_that_does_not_unpickle_reaches_the_app(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)
    try:
        with pytest.raises(RuntimeError, match="TwoArguments: broken at home"):
            ms.request(_raises).result(60)
        assert ms.engine.wait(ms.submit(numbers, {}, executor="thread"), 60).status == "completed"  # still answers
    finally:
        ms.shutdown()


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _until(check, seconds: float = 10) -> bool:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return True
        time.sleep(0.05)
    return check()


def test_an_app_that_exits_without_shutdown_closes_its_engine(tmp_path):
    import subprocess
    import sys

    script = f"""
from ms_flow.main import Workspace
ms = Workspace(app_id="hosted", engine_host="process")
ms.create_or_open_project(name="one", folder={str(tmp_path / "one")!r}, description="", activate=True)
print(ms.engine.process.pid, flush=True)
"""  # no `shutdown`: the interpreter's exit closes the engine
    env = {**os.environ, "MOLSUITE_HOME": str(tmp_path / "home")}
    done = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    assert "process ended" not in done.stdout + done.stderr  # closed, not taken for dead
    assert _until(lambda: not _alive(int(done.stdout.split()[-1])))


def test_a_child_that_stops_answering_is_killed_and_the_call_raises(tmp_path, monkeypatch):
    from ms_flow._api_impl import engine_host
    from ms_flow._api_impl.engine_host import EngineGone

    monkeypatch.setattr(engine_host, "PING_EVERY", 0.2)
    monkeypatch.setattr(engine_host, "HANG_AFTER", 1.0)
    monkeypatch.setenv("MSFLOW_SLOW_MS", "100000")  # only the kill is that slow: it logs anyway
    ms = _workspace(tmp_path, monkeypatch)
    try:
        child = ms.engine.process
        os.kill(child.pid, signal.SIGSTOP)  # alive, and silent
        started = time.monotonic()
        with pytest.raises(EngineGone):
            ms.engine.wait(-1, 30)
        assert time.monotonic() - started < 10
        assert _until(lambda: not child.is_alive())  # killed (a zombie of ours until joined)
        assert "engine process silent, killed, during wait" in (tmp_path / "home" / "logs" / "slow.log").read_text()
    finally:
        ms.shutdown()


def test_a_long_call_to_a_busy_child_that_answers_is_not_killed(tmp_path, monkeypatch):
    from ms_flow._api_impl import engine_host

    monkeypatch.setattr(engine_host, "PING_EVERY", 0.2)
    monkeypatch.setattr(engine_host, "HANG_AFTER", 1.0)
    ms = _workspace(tmp_path, monkeypatch)
    try:
        job_id = ms.submit(numbers, {"n": 2, "nap": 2.5}, executor="thread")  # longer than HANG_AFTER
        assert ms.engine.wait(job_id, 60).status == "completed"
    finally:
        ms.shutdown()


def test_slow_steps_are_logged_when_asked(tmp_path, monkeypatch):
    monkeypatch.setenv("MSFLOW_SLOW_MS", "0")  # everything is that slow
    ms = _workspace(tmp_path, monkeypatch)
    try:
        assert ms.engine.wait(ms.submit(numbers, {"n": 2}, executor="thread"), 60).status == "completed"
    finally:
        ms.shutdown()
    log = (tmp_path / "home" / "logs" / "slow.log").read_text()
    assert "engine process start" in log and "engine call submit" in log
    assert "writer" in log and "of numbers" in log  # written by the engine's process
    assert "engine call wait" not in log


def test_the_engine_package_stays_light_for_workers():
    import subprocess
    import sys

    code = "import sys, ms_flow.engine.flow; assert 'sqlalchemy' not in sys.modules"
    subprocess.run([sys.executable, "-c", code], check=True)


def test_provenance_and_after_cross_to_the_app(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)
    try:
        first = ms.submit(numbers, {"n": 2}, executor="thread")
        second = ms.submit(numbers, {"n": 2}, executor="thread", after=[first])
        assert ms.engine.wait(second, 60).status == "completed"
        snaps = {snap.key: snap for snap in ms.jobs()}
        key = ms.engine.status(second).key
        assert ms.provenance(key)["usage"]["ran_on"]["host"]
        live = ms.engine.status(second)
        assert getattr(live, "after", None) == (ms.engine.status(first).key,), (live, snaps)
    finally:
        ms.shutdown()


def _whose(workspace, add=0):
    """A request: where it ran and which project it saw."""
    if add < 0:
        raise ValueError("negative")
    return os.getpid(), Path(workspace.project_db.db_path).parent.name, add + 1


def test_a_request_reads_in_the_engine_process_and_returns_its_value(tmp_path, monkeypatch):
    ms = _workspace(tmp_path, monkeypatch)
    try:
        pid, project, value = ms.request(_whose, add=41).result(60)
        assert (project, value) == ("one", 42)
        assert pid == ms.engine.process.pid != os.getpid()
        with pytest.raises(ValueError, match="negative"):
            ms.request(_whose, add=-1).result(60)
    finally:
        ms.shutdown()


def test_an_inline_request_runs_on_a_thread_of_this_process(tmp_path, monkeypatch):
    from ms_flow.main import Workspace

    monkeypatch.setenv("MOLSUITE_HOME", str(tmp_path / "home"))
    ms = Workspace(app_id="hosted", engine_host="inline")
    ms.create_or_open_project(name="one", folder=tmp_path / "one", description="", activate=True)
    try:
        assert ms.request(_whose).result(60) == (os.getpid(), "one", 1)
    finally:
        ms.shutdown()


def test_closing_in_the_middle_of_a_message_ends_the_calls_that_wait():
    """The connection has no handle then, and reading it is a TypeError, not an OSError."""
    import multiprocessing
    import struct

    from ms_flow._api_impl.engine_host import EngineGone, _Peer

    mine, theirs = multiprocessing.Pipe()
    header_read, whole = threading.Event(), mine._recv

    def recv(size):
        read = whole(size)
        if size == 4:  # the length of a message: its body is read next
            header_read.set()
            while not mine.closed:
                time.sleep(0.01)
        return read

    mine._recv = recv
    peer, ended = _Peer(mine, None, lambda: None), []

    def ask():
        try:
            peer.call(("workspace", "anything"))
        except EngineGone:
            ended.append(True)

    asking = threading.Thread(target=ask, daemon=True)
    asking.start()
    theirs.recv_bytes()  # the call went out
    os.write(theirs.fileno(), struct.pack("!i", 100))
    assert header_read.wait(10)
    peer.close()
    asking.join(10)
    assert ended == [True]
