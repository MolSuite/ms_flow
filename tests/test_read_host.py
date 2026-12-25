"""The project's reads in a process of their own (`Workspace(read_host="process")`)."""
import os
import signal
import threading
import time

import pytest
from sqlalchemy import text

SETUPS = []


def _pid(_workspace):
    return os.getpid()


def _rows(workspace):
    with workspace.project_db.get_session() as session:
        return [row[0] for row in session.execute(text("SELECT value FROM read_host_test"))]


def _raises(_workspace):
    raise ValueError("a bad filter")


def _nap(_workspace, seconds):
    time.sleep(seconds)


def _was_set_up(_workspace):
    return len(SETUPS)


def _setup(project_db):
    SETUPS.append(project_db)


def _dies(_project_db):
    os._exit(1)


def _open(tmp_path, monkeypatch, setup=None, **kwargs):
    from ms_flow.main import Workspace

    monkeypatch.setenv("MOLSUITE_HOME", str(tmp_path / "home"))
    ms = Workspace(app_id="reads", **{"engine_host": "inline", "read_host": "process", **kwargs})
    ms.reads_setup = setup
    ms.create_or_open_project(name="one", folder=tmp_path / "one", description="", activate=True)
    return ms


def _alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_reads_go_to_their_process_and_see_what_is_written_here(tmp_path, monkeypatch):
    ms = _open(tmp_path, monkeypatch, _setup)
    try:
        reader = ms.read(_pid).result(60)
        assert reader != os.getpid() and ms.request(_pid).result() == os.getpid()
        assert ms.read(_was_set_up).result() == 1
        with ms.project_db.get_session() as session:
            session.execute(text("CREATE TABLE read_host_test (value INTEGER)"))
            session.execute(text("INSERT INTO read_host_test VALUES (1)"))
            session.commit()
        assert ms.read(_rows).result() == [1]
        with pytest.raises(ValueError, match="a bad filter"):  # its own error, not a dead process
            ms.read(_raises).result()
        long = ms.read(_nap, 2)  # one long read does not hold the others
        started = time.perf_counter()
        ms.read(_pid).result()
        assert time.perf_counter() - started < 1 and not long.done()
        ms.create_or_open_project(name="two", folder=tmp_path / "two", description="", activate=True)
        assert ms.read(_pid).result(60) != reader and not _alive(reader)  # each project its own
        last = ms.read(_pid).result()
    finally:
        ms.shutdown()
    assert not _alive(last)


def test_a_reader_that_dies_leaves_its_read_to_the_engine(tmp_path, monkeypatch):
    ms = _open(tmp_path, monkeypatch)
    ms._restart_after = 0  # as if it had lived long
    try:
        first = ms.read(_pid).result(60)
        napping = ms.read(_nap, 0.5)
        threading.Timer(0.1, os.kill, (first, signal.SIGKILL)).start()
        assert napping.result(30) is None  # answered here
        second = ms.read(_pid).result(60)
        assert second not in (first, os.getpid())
    finally:
        ms.shutdown()


def test_a_reader_that_cannot_start_is_given_up(tmp_path, monkeypatch):
    ms = _open(tmp_path, monkeypatch, _dies)
    try:
        assert ms.read(_pid).result(60) == os.getpid()
        deadline = time.monotonic() + 10
        while ms.read_host != "engine" and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ms.read_host == "engine"
    finally:
        ms.shutdown()


def test_without_the_option_there_is_no_such_process(tmp_path, monkeypatch):
    monkeypatch.delenv("MSFLOW_READ_HOST", raising=False)
    ms = _open(tmp_path, monkeypatch, read_host=None)
    try:
        assert ms.read(_pid).result() == os.getpid() and ms._reader is None
    finally:
        ms.shutdown()
