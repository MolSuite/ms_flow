"""The new engine core (`ms_flow.engine`): counters, admission by tokens, feeders, keys, worker death, cancel."""
import os
import queue
import sqlite3
import subprocess
import socket
import sys
import threading
import time
from contextlib import closing

import pytest

from benchmarks.refactor_optimization import workers
from ms_flow.engine import engine as engine_module
from ms_flow.engine import Engine, ProcessExecutor, ThreadExecutor, content_key, launched, report


def test_ray_gpu_probe_and_chunk_placement_use_only_eligible_nodes():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from ms_flow.engine.executors import RayExecutor

    nodes = [{"NodeID": name, "Alive": True, "Resources": {"CPU": 2, "GPU": 1}}
             for name in ("1050ti", "3070", "3080")]
    probe_submitted = []

    def probe_options(*, label_selector):
        node = label_selector["ray.io/node-id"]
        probe_submitted.append(node)
        return SimpleNamespace(remote=lambda: node)

    ray = SimpleNamespace(nodes=lambda: nodes, remote=lambda **_: lambda _: SimpleNamespace(options=probe_options),
                          wait=lambda refs, **_: (refs, []), get=lambda ref: ref != "1050ti")
    executor = RayExecutor.__new__(RayExecutor)
    executor._ray, executor._names, executor.shared = ray, None, True
    executor._sized, executor._flying = {}, set()
    executor._run = Mock()
    executor._finished = lambda *_: None
    eligible = executor.probe_gpu_nodes(lambda: True)
    assert probe_submitted == ["1050ti", "3070", "3080"]
    assert eligible == ("3070", "3080")
    executor.submit(_echo, {"_ray_nodes": list(eligible)}, "gpu-batch", cost=(1, 1, 0))
    assert executor._run.options.call_args.kwargs["num_gpus"] == 1
    assert executor._run.options.call_args.kwargs["label_selector"] == {"ray.io/node-id": "in(3070,3080)"}


def _boom_on_3(payload):
    if payload == 3:
        raise ValueError("three")
    return payload * 2


def _echo(payload):
    if "fail" in payload:
        raise ValueError("asked to")
    return payload


def _nice(payload):
    return os.nice(0)


def _blas_threads(payload):
    return os.environ.get("OPENBLAS_NUM_THREADS")


def _card(payload):
    time.sleep(0.3)  # long enough for the two cards to be held at once
    return os.environ.get("CUDA_VISIBLE_DEVICES")


def _sizes(payloads):
    """A batched function: every payload learns how many travelled with it."""
    if "short" in payloads:
        return []
    if "fail" in payloads:
        raise ValueError("asked to")
    return [len(payloads)] * len(payloads)


def _half_then_held(payload):
    """Says it is halfway and, if held, stays there until the gate file is there."""
    report(0.5)
    open(payload["gate"] + ".said", "w").close()
    while payload["held"] and not os.path.exists(payload["gate"]):
        time.sleep(0.01)
    return payload["idx"]


def _waits_for_a_program(payload):
    """What a coupling task does: starts a program, tells of it and waits for it."""
    program = subprocess.Popen([sys.executable, "-c", f"import time; time.sleep({payload['s']})"])
    launched(program)
    report(0.5)
    if program.wait():
        raise RuntimeError("the program was stopped")
    return os.getpid()


class _Trickle:
    """An executor that runs nothing: the test plays the remote side and says how each chunk ended."""

    capacity, uses_tokens = 1, False

    def __init__(self):
        self.tasks = queue.Queue()

    def bind(self, on_done):
        self.on_done = on_done

    def bind_parts(self, on_part):
        self.on_part = on_part

    def submit(self, fn, payload, tag):
        self.tasks.put(([payload], tag))

    def submit_many(self, fn, payloads, tag, whole=False):
        self.tasks.put((payloads, tag))

    def cancel(self, handle):
        pass

    def shutdown(self):
        pass


class _Gauge:
    """A chunk function that records how many of itself ran at once."""

    def __init__(self):
        self.now = self.peak = 0
        self.lock = threading.Lock()

    def __call__(self, payload):
        with self.lock:
            self.now += 1
            self.peak = max(self.peak, self.now)
        time.sleep(0.02)
        with self.lock:
            self.now -= 1


def test_results_errors_and_terminal_state(monkeypatch):
    results, errors, terminal = {}, {}, []
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        job = engine.submit("thread", _boom_on_3, range(500), on_result=results.__setitem__,
                            on_error=errors.__setitem__, on_terminal=terminal.append)
        snap = engine.wait(job, 30)
        assert (snap.status, snap.chunks_total, snap.chunks_done, snap.chunks_failed) == \
            ("completed_with_errors", 500, 499, 1)
        assert snap.chunks_inflight == 0 and "ValueError: three" in snap.error
        assert len(results) == 499 and sorted(results.values())[:3] == [0, 2, 4]
        assert list(errors) == [content_key(3)] and terminal == [snap]
        assert engine.wait(engine.submit("thread", _boom_on_3, [])).status == "completed"
        assert engine.wait(engine.submit("thread", _boom_on_3, [3])).status == "failed"
        # an ended job is let go of; its last snapshot answers for it, and for the jobs that come after it
        assert not engine._jobs and engine.status(job) == snap and len(engine.jobs()) == 3
        assert engine.wait(engine.submit("thread", _boom_on_3, [1], after=[job]), 30).status == "completed"
        monkeypatch.setattr("ms_flow.engine.engine._REMEMBERED", 2)
        engine.wait(engine.submit("thread", _boom_on_3, [1]), 30)
        with pytest.raises(KeyError):
            engine.status(job)


def test_consecutive_failure_limit_stops_the_feed_and_keeps_successes():
    started, saved = [], []

    def run(index):
        started.append(index)
        if index != 2:
            raise ValueError("engine unavailable")
        return index

    with Engine(cpus=1, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(1))
        job = engine.submit("thread", run, range(100_000), total=100_000, window=1,
                            max_consecutive_failures=3, on_result=lambda _, value: saved.append(value))
        snapshot = engine.wait(job, 10)
        assert snapshot.status == "failed" and snapshot.chunks_failed == 5 and snapshot.chunks_done == 1
        assert "Stopped after 3 consecutive chunk failures" in snapshot.error
        assert "engine unavailable" in snapshot.error
        assert started == list(range(6)) and saved == [2]


def test_cancel_keeping_dependents_lets_them_run():
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(2))
        long = engine.submit("thread", _sleep, [5.0] * 4)
        other = engine.submit("thread", _boom_on_3, [1])
        kept = engine.submit("thread", _boom_on_3, [1], after=[long, other])
        dropped = engine.submit("thread", _boom_on_3, [1], after=[long])
        engine.cancel(dropped, keep_dependents=True)  # waits for nothing of its own: only it ends
        engine.cancel(long, keep_dependents=True)
        assert engine.wait(kept, 30).status == "completed"  # after `other`, not failed with `long`
        assert engine.status(long).status == "canceled" and engine.status(dropped).status == "canceled"
        # the default still fails the jobs that wait for the canceled one
        first = engine.submit("thread", _sleep, [5.0])
        after = engine.submit("thread", _boom_on_3, [1], after=[first])
        engine.cancel(first)
        assert engine.wait(after, 30).status == "failed"


def test_failing_source_and_failing_callback():
    def source():
        yield 1
        raise RuntimeError("no more rows")

    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(2))
        snap = engine.wait(engine.submit("thread", _boom_on_3, source()), 30)
        assert snap.status == "failed" and snap.chunks_done == 1 and "no more rows" in snap.error
        snap = engine.wait(engine.submit("thread", _boom_on_3, [1, 2], on_result=lambda k, r: 1 / 0), 30)
        assert snap.status == "failed" and snap.chunks_failed == 2 and "ZeroDivisionError" in snap.error


def test_results_are_taken_in_groups_and_done_only_once_taken():
    written, sizes, errors, go = {}, [], {}, threading.Event()

    def write(pairs):  # all or nothing, as a transaction is
        sizes.append(len(pairs))
        if len(sizes) == 1:
            go.wait(10)  # a slow first write: what ends meanwhile queues up behind it
        if any(result == 8 for _, result in pairs):
            raise ValueError("cannot store 8")
        written.update(pairs)

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        with pytest.raises(ValueError):
            engine.submit("thread", _boom_on_3, [1], on_result=print, on_results=write)
        job = engine.submit("thread", _boom_on_3, range(200), window=200, on_results=write,
                            on_error=errors.__setitem__)
        while engine.status(job).chunks_inflight < 199:  # 3 raised; the rest ended or is being written
            time.sleep(0.01)
        time.sleep(0.1)
        assert engine.status(job).chunks_done == 0  # ended is not done: nothing has been taken yet
        assert engine.status(job).tasks_running == 0  # in flight, yet nothing runs: all wait on the write
        go.set()
        snap = engine.wait(job, 30)
        assert (snap.status, snap.chunks_done, snap.chunks_failed) == ("completed_with_errors", 198, 2)
        assert max(sizes) > 100  # one call for what had queued up, then one each to find the bad one
        assert len(written) == 198 and content_key(4) not in written
        assert "cannot store 8" in errors[content_key(4)] and "three" in errors[content_key(3)]


def _short(payload):
    time.sleep(0.02)
    return payload


def test_results_arriving_one_by_one_are_held_into_groups():
    """A callback with a fixed cost (a commit) is called once for several results that arrive one
    by one; what is held never keeps a worker idle, and the last results are not held (nothing
    else of the job runs)."""
    sizes = []

    def write(pairs):
        sizes.append(len(pairs))

    def timed(**callback):
        start = time.perf_counter()
        snap = engine.wait(engine.submit("thread", _short, range(200), window=16, **callback), 30)
        assert snap.chunks_done == 200
        return time.perf_counter() - start

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        fed = timed()  # nothing delivered, nothing held: the workers' pace on this machine
        took = timed(on_results=write)
        assert sum(sizes) == 200
        assert len(sizes) <= 200 // 3, sizes  # one at a time before
        # 200 x 20 ms on 4 threads is 1 s when the workers stay fed; a slow machine (a macOS
        # runner sleeps long) is measured against itself, not against that second.
        assert took < 1.5 * fed + 0.5, (took, fed)


def _sleep(payload):
    time.sleep(payload)
    return payload


def test_a_few_results_ending_together_are_not_held_for_more():
    """Held only while more of the job keep coming: three tasks ending together reach the
    callback at once, not a `_DELIVER_WAIT` later, though the job still runs a long one."""
    came = []

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        start = time.perf_counter()
        job = engine.submit("thread", _sleep, [0.05, 0.05, 0.05, 3.0],
                            on_results=lambda pairs: came.append((time.perf_counter() - start, len(pairs))))
        while sum(n for _, n in came) < 3 and time.perf_counter() - start < 2.5:
            time.sleep(0.01)
        assert sum(n for _, n in came[:3]) == 3 and came[-1][0] < 0.6, came
        engine.wait(job, 30)


def test_a_slow_writer_gets_fewer_larger_groups():
    """Results 0.25 s apart each went alone (the quiet gap is 0.2 s); a callback that takes
    0.1 s makes them wait 1 s (`_WRITE_SHARE`), so the writer pays its cost for several."""
    sizes = []

    def write(pairs):
        sizes.append(len(pairs))
        time.sleep(0.1)

    with Engine(cpus=1, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(1))
        snap = engine.wait(engine.submit("thread", _sleep, [0.25] * 10, window=16, on_results=write), 30)
    assert snap.chunks_done == 10 and sum(sizes) == 10
    assert len(sizes) <= 5, sizes


@pytest.mark.parametrize("cost, expected", [
    ({"cpu": 2}, 4),                # 8 CPUs / 2
    ({"mem_mb": 400}, 2),           # 1000 MB / 400
    ({"gpu": 1}, 1),                # one card
    ({"cpu": 1, "max_cpu": 3}, 3),  # the job's own cap
    ({"window": 5}, 5),
])
def test_admission_by_tokens(cost, expected):
    gauge = _Gauge()
    with Engine(cpus=8, gpus=1, mem_mb=1000) as engine:
        engine.register("thread", ThreadExecutor(16, uses_tokens=True))
        snap = engine.wait(engine.submit("thread", gauge, range(60), **cost), 30)
        assert snap.status == "completed" and gauge.peak == expected
        assert engine.tokens.free == [8, 1, 1000]


def test_a_chunk_can_carry_its_own_cost_and_key():
    gauge, seen, errors = _Gauge(), [], {}

    def fn(payload):
        seen.append(payload)
        gauge(payload)

    heavy = [{"n": i, "_cpu_required": 4, "_key": f"heavy-{i}"} for i in range(10)]
    with Engine(cpus=8, mem_mb=1000) as engine:
        engine.register("thread", ThreadExecutor(16, uses_tokens=True))
        snap = engine.wait(engine.submit("thread", fn, heavy + [{"n": 99, "_mem_mb": 5000}],
                                         on_error=errors.__setitem__), 30)
        assert (snap.status, snap.chunks_done, snap.chunks_failed) == ("completed_with_errors", 10, 1)
        assert gauge.peak == 2 and seen[0] == {"n": 0} and heavy[0]["_cpu_required"] == 4
        assert list(errors) == [content_key({"n": 99})] and "can never run" in snap.error
        assert engine.tokens.free == [8, 0, 1000]


class _Costed(ThreadExecutor):
    """An executor that does its own accounting, as Ray does: it is told what each task needs."""
    wants_cost = True

    def __init__(self):
        super().__init__(4)
        self.costs = []

    def submit(self, fn, payload, tag, cost=(1, 0, 0)):
        self.costs.append(cost)
        return super().submit(fn, payload, tag)


def test_an_executor_that_does_its_own_accounting_is_told_what_each_chunk_needs():
    costed = _Costed()
    with Engine(cpus=8) as engine:
        engine.register("own", costed)
        payloads = [{"n": 0, "_gpu_required": 1}, {"n": 1}, {"n": 2, "_cpu_required": 3, "_mem_mb": 50}]
        assert engine.wait(engine.submit("own", _echo, payloads, cpu=2), 30).status == "completed"
    assert sorted(costed.costs) == [(2, 0, 0), (2, 1, 0), (3, 0, 50)]


def test_tasks_must_fit_cpu_and_memory_on_the_same_node():
    costed = _Costed()
    costed.node_resources = lambda **_: ((4, 0, 8192), (4, 0, 8192), (4, 0, 8192), (8, 0, 1024))
    with Engine() as engine:
        engine.register("ray", costed)
        with pytest.raises(ValueError, match="no single node"):
            engine.submit("ray", _echo, [{"n": 1}], cpu=6, mem_mb=2048)
        errors = []
        chunks = [{"n": 1, "_cpu_required": 6, "_mem_mb": 2048}, {"n": 2, "_cpu_required": 6}]
        ended = engine.wait(engine.submit("ray", _echo, chunks,
                                         on_error=lambda _, error: errors.append(error)), 5)
        assert ended.chunks_failed == 1
        assert ended.chunks_done == 1
        assert "no single node" in errors[0]
    assert costed.costs == [(6, 0, 0)]


def test_an_executor_with_a_total_gets_only_the_tasks_it_has_room_for():
    """Ray with 4 CPUs and one GPU took 4 GPU tasks at once and ran one: the other three waited
    in its queue, counted as running. With its total said, the engine hands it one at a time."""
    costed, gauge = _Costed(), []
    costed.total = (4, 1, 0)
    lock, running = threading.Lock(), [0]

    def held(payload):
        with lock:
            running[0] += 1
            gauge.append(running[0])
        time.sleep(0.05)
        with lock:
            running[0] -= 1
        return payload

    with Engine(cpus=8) as engine:
        engine.register("own", costed)
        assert engine.wait(engine.submit("own", held, range(4), gpu=1), 30).status == "completed"
        assert max(gauge) == 1
        gauge.clear()
        assert engine.wait(engine.submit("own", held, range(8)), 30).status == "completed"
        assert max(gauge) == 4  # CPU tasks still fill the CPUs


def test_a_cpu_job_runs_beside_a_gpu_job_on_what_the_gpu_job_leaves():
    """Two Ray nodes, one GPU each: a GPU coupling held every CPU in waiting tasks, and a CPU
    coupling sent after it waited for all of them. It runs now on the CPUs the GPU job leaves."""
    costed, lock = _Costed(), threading.Lock()
    costed.total = (4, 1, 0)
    running, both = {"gpu": 0, "cpu": 0}, []

    def held(kind):
        def run(payload):
            with lock:
                running[kind] += 1
                both.append(dict(running))
            time.sleep(0.05)
            with lock:
                running[kind] -= 1
            return payload
        return run

    with Engine(cpus=8) as engine:
        engine.register("own", costed)
        gpu = engine.submit("own", held("gpu"), range(6), gpu=1)
        cpu = engine.submit("own", held("cpu"), range(12))
        assert {engine.wait(gpu, 30).status, engine.wait(cpu, 30).status} == {"completed"}
    assert max(seen["gpu"] for seen in both) == 1
    assert any(seen["gpu"] and seen["cpu"] == 3 for seen in both)  # side by side, on all that is left

def test_content_key_is_the_same_in_another_process():
    payload = {"guest": "CCO", "anchor": ["1abc", 7], "box": (1.5, 2.0)}
    code = f"from ms_flow.engine import content_key; print(content_key({payload!r}).hex())"
    other = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                           env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)})
    assert other.stdout.strip() == content_key(payload).hex() and len(content_key(payload)) == 16
    assert content_key({"guest": "CCN"}) != content_key({"guest": "CCO"})
    assert content_key(threading.Lock()) != content_key(threading.Lock())  # unknown content: never equal


def test_the_source_runs_off_the_loop_and_only_a_window_ahead():
    read, gate = [], threading.Event()

    def slow():
        for i in range(3):
            time.sleep(0.3)
            yield i

    def counted():
        for i in range(1000):
            read.append(i)
            yield i

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        slow_job = engine.submit("thread", _boom_on_3, slow())
        quick = engine.wait(engine.submit("thread", _boom_on_3, range(4, 200)), 30)
        assert quick.finished_at - quick.started_at < 0.25  # a slow source holds only its own job
        assert engine.wait(slow_job, 30).chunks_done == 3

        held = engine.submit("thread", lambda payload: gate.wait(10), counted(), window=5)
        time.sleep(0.2)
        assert len(read) <= 5 + 5 + 1  # in flight, read ahead, and the one waiting for room
        gate.set()
        assert engine.wait(held, 30).chunks_done == 1000


def test_chunk_that_can_never_run_is_refused():
    with Engine(cpus=2, mem_mb=100) as engine:
        engine.register("thread", ThreadExecutor(2, uses_tokens=True))
        with pytest.raises(ValueError):
            engine.submit("thread", _boom_on_3, [1], mem_mb=200)
        with pytest.raises(ValueError):
            engine.submit("nope", _boom_on_3, [1])


def test_cancel_and_close_release_everything():
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(2, uses_tokens=True))
        job = engine.submit("thread", workers.nap, [{"s": 0.05}] * 200)
        engine.cancel(job)
        assert engine.wait(job, 10).status == "canceled"
        assert engine.wait(engine.submit("thread", _boom_on_3, range(3)), 10).chunks_done == 3
        for _ in range(100):  # a canceled chunk that was already running keeps its CPU until it ends
            if engine.tokens.free[0] == 2:
                break
            time.sleep(0.01)
        assert engine.tokens.free[0] == 2
        left = engine.submit("thread", workers.nap, [{"s": 0.05}] * 200)
    assert engine.status(left).status == "interrupted"
    with pytest.raises(RuntimeError):
        engine.submit("thread", _boom_on_3, [1])


def test_a_job_waits_for_the_jobs_it_comes_after():
    produced, gate = [], threading.Event()

    def first(payload):
        gate.wait(10)
        return payload

    def from_first():  # read only once the first job is over
        yield from list(produced)

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        a = engine.submit("thread", first, range(20), on_result=lambda key, result: produced.append(result))
        b = engine.submit("thread", _boom_on_3, from_first(), after=[a])
        c = engine.submit("thread", _boom_on_3, [1], after=[b])
        bad = engine.submit("thread", _boom_on_3, [3])
        d = engine.submit("thread", _boom_on_3, [1], after=[a, bad])
        e = engine.submit("thread", _boom_on_3, [1], after=[d])
        assert engine.wait(e, 30).status == "failed" and f"job {d}" in engine.status(e).error
        assert "ended as failed" in engine.status(d).error and engine.status(b).status == "waiting"
        engine.cancel(c)
        assert engine.wait(c, 30).status == "canceled"
        gate.set()
        done = engine.wait(b, 30)
        assert (done.status, done.chunks_done, done.chunks_failed) == ("completed_with_errors", 19, 1)
        with pytest.raises(KeyError):
            engine.submit("thread", _boom_on_3, [1], after=[999])


def test_a_higher_priority_takes_the_cpus_it_can_before_a_lower_one_gets_any():
    started, gate = [], threading.Event()

    def low(payload):
        started.append("low")
        gate.wait(10)

    def high(payload):
        started.append("high")

    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(8, uses_tokens=True))
        a = engine.submit("thread", low, range(10), cpu=1)
        deadline = time.monotonic() + 10
        while len(started) < 4 and time.monotonic() < deadline:
            time.sleep(0.01)
        b = engine.submit("thread", high, range(6), cpu=1, priority=1)
        time.sleep(0.2)  # its chunks are fed
        gate.set()
        assert engine.wait(a, 30).status == engine.wait(b, 30).status == "completed"
    assert started[:10] == ["low"] * 4 + ["high"] * 6


@pytest.mark.slow
def test_a_freed_cpu_goes_to_the_job_of_the_level_running_fewest_tasks():
    """One CPU at a time used to go back to the oldest job: a second job never got one."""
    started, release = [], threading.Semaphore(0)

    def old(payload):
        started.append("old")
        release.acquire(timeout=10)

    def new(payload):
        started.append("new")

    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(8, uses_tokens=True))
        a = engine.submit("thread", old, range(6), cpu=1)
        deadline = time.monotonic() + 10
        while len(started) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        b = engine.submit("thread", new, range(3), cpu=1)
        time.sleep(0.2)  # its chunks are fed, and wait for a CPU
        release.release()  # one CPU frees
        deadline = time.monotonic() + 10
        while len(started) < 3 and time.monotonic() < deadline:
            time.sleep(0.01)
        for _ in range(6):
            release.release()
        assert engine.wait(a, 30).status == engine.wait(b, 30).status == "completed"
    assert started[:3] == ["old", "old", "new"]


def test_worker_death_costs_one_chunk():
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(4))
        first = engine.wait(engine.submit("process", workers.die_on_7, [{"idx": i} for i in range(40)]), 120)
        assert (first.status, first.chunks_done, first.chunks_failed) == ("completed_with_errors", 39, 1)
        assert "worker process died" in first.error
        second = engine.wait(engine.submit("process", workers.noop, [{"idx": i} for i in range(20)]), 60)
        assert (second.status, second.chunks_done, second.peak_mem_mb > 0) == ("completed", 20, True)
        assert engine.tokens.free[0] == 4


class _CountingPool(ProcessExecutor):
    tasks = 0

    def submit(self, *args, **options):
        self.tasks += 1
        self.sizes.append(len(args[1]) if len(args) > 3 else 1)  # a fourth argument: a shared task
        return super().submit(*args, **options)


@pytest.mark.slow
def test_short_chunks_share_a_task_and_long_ones_do_not(monkeypatch):
    results, errors = {}, {}
    with Engine(cpus=4, mem_mb=0) as engine:
        pool = _CountingPool(4)
        pool.sizes = []
        engine.register("process", pool)
        payloads = [{"idx": i} for i in range(5000)]
        payloads[7]["fail"] = True
        short = engine.wait(engine.submit("process", _echo, payloads, on_result=results.__setitem__,
                                          on_error=errors.__setitem__), 120)
        assert (short.status, short.chunks_done, short.chunks_failed) == ("completed_with_errors", 4999, 1)
        assert list(errors) == [content_key(payloads[7])] and "ValueError" in short.error
        assert len(results) == 4999 and results[content_key(payloads[8])] == {"idx": 8}
        assert pool.tasks < 1000 and engine.tokens.free[0] == 4

        # A chunk worth a task of its own gets one. A loaded machine (the suite in parallel) makes
        # trips of several ms, and 100 of them outlast 0.2 s: the engine rightly packs two then.
        monkeypatch.setattr(engine_module, "_TRIPS", 1)
        pool.tasks = 0
        long = engine.wait(engine.submit("process", workers.nap, [{"idx": i, "s": 0.2} for i in range(40)]), 120)
        assert (long.status, long.chunks_done, pool.tasks) == ("completed", 40, 40)

        pool.sizes = []  # the last chunks of a job are shared out among the workers, not packed into one
        tail = engine.wait(engine.submit("process", workers.nap, [{"idx": i, "s": 0.02} for i in range(80)]), 120)
        assert tail.chunks_done == 80 and max(pool.sizes) > 1 and pool.sizes[-3:] == [1, 1, 1]

        # a dead worker costs the chunk that killed it, not the ones that shared its task
        pool.tasks = 0
        payloads = [{"idx": i} for i in range(8, 3008)]
        payloads[2000] = {"idx": 7}
        died = engine.wait(engine.submit("process", workers.die_on_7, payloads), 120)
        assert (died.status, died.chunks_done, died.chunks_failed) == ("completed_with_errors", 2999, 1)
        assert "worker process died" in died.error and pool.tasks < 1500 and engine.tokens.free[0] == 4


@pytest.mark.slow
def test_a_window_the_caller_set_is_never_packed_under_a_task_per_worker():
    # Short chunks pack many to a task; under a window the caller fixed, packs that big leave
    # room for fewer tasks than workers, and the rest of the pool waits (an import of 14 workers
    # ran 3 tasks at a time behind a window of 32).
    with Engine(cpus=4, mem_mb=0) as engine:
        pool = _CountingPool(4)
        pool.sizes = []
        engine.register("process", pool)
        done = engine.wait(engine.submit("process", _echo, [{"idx": i} for i in range(2000)], window=8), 120)
        assert done.chunks_done == 2000 and pool.sizes and max(pool.sizes) <= 8 // 4, max(pool.sizes)


@pytest.mark.slow
def test_a_window_that_does_not_grow_stays_the_default_and_packs_under_it():
    from ms_flow.engine.engine import default_window

    with Engine(cpus=4, mem_mb=0) as engine:
        pool = _CountingPool(4)
        pool.sizes = []
        engine.register("process", pool)
        job_id = engine.submit("process", _echo, [{"idx": i} for i in range(2000)], grow_window=False)
        job = engine._jobs[job_id]
        done = engine.wait(job_id, 120)
        assert done.chunks_done == 2000 and job.window == default_window(4) == 8
        assert pool.sizes and max(pool.sizes) <= 8 // 4, max(pool.sizes)


@pytest.mark.slow
def test_chunks_that_turn_slow_never_leave_workers_idle_behind_a_shrunk_window():
    # Fast chunks first pack many to a task; once they turn slow the packs shrink, and so did the
    # window, below what the big tasks still held: the job sent nothing until they drained.
    payloads = [{"idx": i, "s": 0.005} for i in range(12)] + [{"idx": i, "s": 0.3} for i in range(12, 132)]
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(4))
        job_id = engine.submit("process", workers.nap, payloads)
        job, worst = engine._jobs[job_id], 0
        while job.finished.wait(0.02) is False:
            worst = max(worst, job.open - job.window)
        assert engine.status(job_id).chunks_done == 132
    assert worst <= 0, f"{worst} chunks in flight past the window"


@pytest.mark.parametrize("thread", [False, True], ids=["worker", "thread-host"])
def test_a_worker_that_is_slow_to_start_does_not_make_its_tasks_bigger(monkeypatch, thread):
    # A fresh worker's first trip also starts it and imports what the function needs: taken as
    # what every trip costs, it packed chunks of a second into tasks of minutes.
    from benchmarks.refactor_optimization import slow_start

    # An import takes seconds. Normal scheduler jitter in a parallel suite takes milliseconds.
    monkeypatch.setattr(engine_module, "_TRIPS", 10)
    with Engine(cpus=4, mem_mb=0) as engine:
        pool = _CountingPool(4)
        pool.sizes = []
        engine.register("process", pool)
        job = engine.wait(engine.submit("process", slow_start.nap, [{"idx": i, "s": 0.5} for i in range(24)],
                                        thread=thread), 120)
    assert job.chunks_done == 24 and max(pool.sizes) == 1, pool.sizes


def test_a_job_says_what_its_tasks_do_and_how_long_a_chunk_takes():
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(2))
        job_id = engine.submit("thread", workers.nap, [{"idx": i, "s": 0.05} for i in range(6)], steps=("nap", "answer"))
        snapshot = engine.wait(job_id, 30)
    assert snapshot.task_steps == ("nap", "answer") and snapshot.chunks_per_task == 1
    assert 0.04 < snapshot.chunk_seconds < 0.5


class _FarPool(_CountingPool):
    """A pool whose every task costs 10 ms to hand out, as a remote one's would."""

    def submit(self, *args, **options):
        time.sleep(0.01)
        return super().submit(*args, **options)


@pytest.mark.slow
def test_where_a_task_costs_more_to_hand_out_more_chunks_share_it():
    typical = {}
    for pool in (_CountingPool(4), _FarPool(4)):
        pool.sizes = []
        with Engine(cpus=4, mem_mb=0) as engine:
            engine.register("process", pool)
            job = engine.wait(engine.submit("process", workers.nap, [{"idx": i, "s": 0.005} for i in range(2000)]), 120)
            assert job.chunks_done == 2000
        typical[type(pool)] = sorted(pool.sizes)[len(pool.sizes) // 2]  # a task's, past the start
    assert typical[_CountingPool] < 40 <= typical[_FarPool], typical


@pytest.mark.slow
def test_a_task_that_needs_a_card_sees_the_one_it_holds(monkeypatch):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "5,7")  # what the queue gave the job
    got = {}
    with Engine(cpus=4, gpus=2, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(4, gpus=2))
        for thread in (False, True):  # one on a thread goes to a worker all the same
            got.clear()
            snap = engine.wait(engine.submit("process", _card, list(range(6)), gpu=1, thread=thread,
                                             on_result=got.__setitem__), 60)
            assert snap.chunks_done == len(got) == 6 and set(got.values()) == {"5", "7"}
        got.clear()
        engine.wait(engine.submit("process", _card, list(range(4)), gpu=0.5, on_result=got.__setitem__), 60)
        assert len(got) == 4 and set(got.values()) == {"5", "7"}


@pytest.mark.skipif(not hasattr(os, "nice"), reason="POSIX only")
def test_workers_give_the_cpu_way_to_the_app():
    from ms_flow.engine.executors import WORKER_NICE

    got = {}
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(2))
        for thread in (False, True):  # a worker, and the process the tasks on a thread wait in
            got.clear()
            engine.wait(engine.submit("process", _nice, [0], thread=thread, on_result=got.__setitem__), 60)
            assert list(got.values()) == [min(19, os.nice(0) + WORKER_NICE)]


def test_a_worker_keeps_numpy_to_one_blas_thread_unless_told(monkeypatch):
    """`import numpy` started 15 OpenBLAS threads that burned ~1 s of CPU per process
    (2026-11-25), on cores the tasks of the engine and the user's programs hold."""
    for told, expected in ((None, "1"), ("3", "3")):
        if told is None:
            monkeypatch.delenv("OPENBLAS_NUM_THREADS", raising=False)
        else:
            monkeypatch.setenv("OPENBLAS_NUM_THREADS", told)
        got = {}
        with Engine(cpus=2, mem_mb=0) as engine:
            engine.register("process", ProcessExecutor(2))
            for thread in (False, True):
                got.clear()
                engine.wait(engine.submit("process", _blas_threads, [0], thread=thread, on_result=got.__setitem__), 60)
                assert list(got.values()) == [expected], (told, thread)


@pytest.mark.slow
def test_a_batch_of_a_set_size_and_a_function_that_takes_it_whole():
    sizes, errors = {}, {}
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(4))
        engine.register("thread", ThreadExecutor(4))
        with pytest.raises(ValueError, match="one chunk to a task"):
            engine.submit("thread", _echo, [1], batch=2)

        def slowly():  # the source trickles in: a task still waits for its ten
            for i in range(95):
                time.sleep(0.001)
                yield i

        snap = engine.wait(engine.submit("process", _sizes, slowly(), batch=10, batched=True, autobatch=False,
                                         on_result=sizes.__setitem__), 60)
        assert (snap.status, snap.chunks_done) == ("completed", 95)
        assert sorted(sizes.values()) == [5] * 5 + [10] * 90
        # left to the engine a batched function still gets a list, of one to begin with
        sizes.clear()
        assert engine.wait(engine.submit("process", _sizes, ["a"], batched=True, on_result=sizes.__setitem__), 60).chunks_done == 1
        assert list(sizes.values()) == [1]
        # set size, one payload at a time
        assert engine.wait(engine.submit("process", _echo, [f"p{i}" for i in range(25)], batch=10), 60).chunks_done == 25
        # raising, or answering short, fails the batch it happened in and no other
        payloads = [f"p{i}" for i in range(8)] + ["fail", "p9"] + ["short"] + [f"q{i}" for i in range(9)]
        snap = engine.wait(engine.submit("process", _sizes, payloads + [f"r{i}" for i in range(10)], batch=10, batched=True, autobatch=False,
                                         on_error=errors.__setitem__), 60)
        assert (snap.status, snap.chunks_done, snap.chunks_failed) == ("completed_with_errors", 10, 20)
        assert "asked to" in errors[content_key("p9")] and "0 results for 10 payloads" in errors[content_key("q0")]


def test_retries_time_limit_and_cancel_that_kills(tmp_path):
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(4))
        engine.register("thread", ThreadExecutor(2))
        engine.attach("project", tmp_path / "executor.db")

        # fails twice, works the third time: done, and nobody is told of an error
        errors = []
        flaky = [{"idx": 0, "path": str(tmp_path / "a"), "fails": 2}, {"idx": 1, "path": str(tmp_path / "b"), "fails": 9}]
        snap = engine.wait(engine.submit("process", workers.flaky, flaky, retries=2, retry_wait=0.01, journal="project",
                                         on_error=lambda key, error: errors.append(key)), 60)
        assert (snap.status, snap.chunks_done, snap.chunks_failed, snap.chunks_retried) == \
            ("completed_with_errors", 1, 1, 4)
        assert errors == [content_key(flaky[1])] and (tmp_path / "b").read_text() == "xxx"
        with closing(sqlite3.connect(tmp_path / "executor.db")) as db:
            assert db.execute("SELECT attempt FROM chunks").fetchall() == [(3,)]  # the one that failed for good

        # a chunk that hangs is cut at the limit; the ones that fell with it are not charged
        naps = [{"idx": i, "s": 60 if i == 5 else 0.2} for i in range(12)]
        began = time.perf_counter()
        snap = engine.wait(engine.submit("process", workers.nap, naps, timeout=1.0), 60)
        assert (snap.status, snap.chunks_done, snap.chunks_failed, snap.chunks_retried) == \
            ("completed_with_errors", 11, 1, 0)
        assert "timed out" in snap.error and time.perf_counter() - began < 15

        with pytest.raises(ValueError, match="cannot stop a running chunk"):
            engine.submit("thread", _echo, [{}], timeout=1.0)

        # canceling stops what is running, and a job sharing the executor still ends well
        hung = engine.submit("process", workers.nap, [{"idx": i, "s": 60} for i in range(2)])
        other = engine.submit("process", workers.nap, [{"idx": i, "s": 0.3} for i in range(6)])
        time.sleep(1.0)
        engine.cancel(hung)
        assert engine.wait(hung, 10).status == "canceled"
        assert (engine.wait(other, 30).status, engine.status(other).chunks_done) == ("completed", 6)
        deadline = time.monotonic() + 5
        while engine.tokens.free[0] != 4 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert engine.tokens.free[0] == 4


def test_a_task_that_waits_for_a_program_runs_on_a_thread_of_the_pool():
    def flying(job_id, progress):
        deadline = time.monotonic() + 30
        while [task.progress for task in engine.tasks(job_id)] != progress:
            assert time.monotonic() < deadline, engine.tasks(job_id)
            time.sleep(0.01)

    def free():
        deadline = time.monotonic() + 5
        while engine.tokens.free[0] != 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        return engine.tokens.free[0]

    with Engine(cpus=2, mem_mb=0) as engine:
        pool = ProcessExecutor(4)
        engine.register("process", pool)

        # in one process that is not this one, as many at once as there are CPUs, each one saying how far it is
        pids = []
        job_id = engine.submit("process", _waits_for_a_program, [{"s": 0.5, "idx": i} for i in range(4)], thread=True,
                               total=4, on_result=lambda key, pid: pids.append(pid))
        flying(job_id, [0.5, 0.5])
        assert engine.wait(job_id, 30).status == "completed" and len(set(pids)) == 1 and pids[0] != os.getpid()
        assert not pool._pool._processes  # and no worker was started for them

        # stopped with that process and its programs: canceled, or running past its time
        hung = engine.submit("process", _waits_for_a_program, [{"s": 60, "idx": i} for i in range(2)], thread=True, total=2)
        flying(hung, [0.5, 0.5])
        engine.cancel(hung)
        assert engine.wait(hung, 10).status == "canceled" and free() == 2
        late = [{"s": 60 if i == 1 else 0.2, "idx": i} for i in range(6)]
        snap = engine.wait(engine.submit("process", _waits_for_a_program, late, thread=True, timeout=1.0), 60)
        assert (snap.status, snap.chunks_done, snap.chunks_failed) == ("completed_with_errors", 5, 1)
        assert "timed out" in snap.error and free() == 2


def _dies(payload):
    os._exit(3)


def test_a_task_on_a_thread_that_takes_its_process_down_fails_alone():
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(2))
        snap = engine.wait(engine.submit("process", _dies, [1], thread=True), 30)
        assert (snap.status, snap.chunks_failed) == ("failed", 1) and "process died" in snap.error
        assert engine.wait(engine.submit("process", workers.nap, [{"idx": 0, "s": 0}], thread=True), 30).chunks_done == 1


def test_the_workers_of_the_pool_leave_when_idle_and_come_back():
    with Engine(cpus=2, mem_mb=0) as engine:
        pool = ProcessExecutor(2, idle=0.5)
        engine.register("process", pool)
        naps = [{"idx": i, "s": 0.2} for i in range(4)]
        assert engine.wait(engine.submit("process", workers.nap, naps), 30).status == "completed"
        deadline = time.monotonic() + 15
        while pool._pool._processes:
            assert time.monotonic() < deadline, pool._pool._processes
            time.sleep(0.05)
        assert engine.wait(engine.submit("process", workers.nap, naps), 30).chunks_done == 4

        # and so does the process of the tasks on a thread
        waits = [{"s": 0.1, "idx": i} for i in range(2)]
        assert engine.wait(engine.submit("process", _waits_for_a_program, waits, thread=True), 30).chunks_done == 2
        host = pool._host
        deadline = time.monotonic() + 15  # not join(): loky's returns once the pipe closes, a little before the exit
        while host.process.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert host.over and not host.process.is_alive()
        assert engine.wait(engine.submit("process", _waits_for_a_program, waits, thread=True), 30).chunks_done == 2
        assert pool._host is not host


def test_progress_counts_how_far_the_running_chunks_are(tmp_path):
    def held(n, which, gate):
        return [{"idx": i, "held": which(i), "gate": str(tmp_path / gate)} for i in range(n)]

    def reaches(job_id, progress):
        deadline = time.monotonic() + 30
        while (snap := engine.status(job_id)).progress != progress:
            assert time.monotonic() < deadline, snap
            time.sleep(0.01)
        return snap

    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("process", ProcessExecutor(2))
        engine.register("thread", ThreadExecutor(2))

        # few chunks: each one is watched, and what it reports counts
        few = engine.submit("process", _half_then_held, held(2, lambda i: True, "few"), total=2)
        assert reaches(few, 0.5).chunks_done == 0
        tasks = engine.tasks(few)  # and each one is told apart: what it runs and how far it is
        assert sorted((task.input[-9:], task.chunks, task.attempt, task.progress) for task in tasks) == \
            [(f"'idx': {i}}}", 1, 1, 0.5) for i in range(2)]
        assert all(0 < task.seconds < 30 for task in tasks)
        (tmp_path / "few").touch()
        assert engine.wait(few, 30).progress == 1.0 and engine.tasks(few) == []

        # chunks sharing a task: the worker counts the ones it ends, whatever they report
        packed = engine.submit("process", _half_then_held, held(8, lambda i: i % 4 == 3, "packed"), total=8, batch=4)
        assert reaches(packed, 0.875).chunks_done == 0  # three ended and one halfway, in each of the two tasks
        assert [(task.chunks, task.progress) for task in engine.tasks(packed)] == [(4, 0.875)] * 2
        (tmp_path / "packed").touch()
        assert engine.wait(packed, 30).progress == 1.0

        # not watched (many chunks where watching has a price, or an executor that cannot tell): the
        # chunks that ended, no more
        priced = ProcessExecutor(2)
        priced.watches_all = False  # what an executor of far tasks is
        engine.register("priced", priced)
        for executor, n in (("priced", 6), ("thread", 2)):
            job_id = engine.submit(executor, _half_then_held, held(n, lambda i: True, executor), total=n)
            while not (tmp_path / f"{executor}.said").exists():
                time.sleep(0.01)
            assert engine.status(job_id).progress == 0.0
            assert [task.progress for task in engine.tasks(job_id)] == [None] * 2  # in flight, how far unknown
            (tmp_path / executor).touch()
            assert engine.wait(job_id, 30).progress == 1.0

        # unless the job asks for it, or watching costs nothing: the process pool, however many chunks
        for executor, options in (("priced", {"progress": True}), ("process", {})):
            asked = engine.submit(executor, _half_then_held, held(6, lambda i: True, executor + "-asked"), total=6,
                                  **options)
            reaches(asked, 0.5 * 2 / 6)
            (tmp_path / (executor + "-asked")).touch()
            assert engine.wait(asked, 30).progress == 1.0

        # no total until the source ends: nothing to be a part of
        ended = threading.Event()

        def source():
            yield {}
            ended.wait(30)

        unknown = engine.submit("thread", _echo, source())
        while engine.status(unknown).chunks_done != 1:
            time.sleep(0.01)
        assert engine.status(unknown).progress is None
        ended.set()
        assert engine.wait(unknown, 30).progress == 1.0


def test_the_chunks_of_a_task_can_end_ahead_of_it():
    remote, got = _Trickle(), []
    with Engine(cpus=1) as engine:
        engine.register("remote", remote)
        job = engine.submit("remote", _echo, ["a", "b", "c"], batch=3, retries=1, retry_wait=0,
                            on_result=lambda key, result: got.append(result))
        payloads, task = remote.tasks.get(timeout=5)
        assert payloads == ["a", "b", "c"]
        remote.on_part(task, 0, "error", None, "no luck")  # the one the task goes by: it runs again
        remote.on_part(task, 1, "done", "B", None)
        while engine.status(job).chunks_done < 1:  # counted and delivered with its task still running
            time.sleep(0.005)
        assert got == ["B"] and remote.tasks.empty()
        remote.on_done(task, "done", [("never", None), None, ("C", None)], None, 0)
        payloads, again = remote.tasks.get(timeout=5)
        assert payloads == ["a"] and again is not task
        remote.on_done(again, "done", "A", None, 0)
        end = engine.wait(job, timeout=5)
    assert (end.status, end.chunks_done, end.chunks_failed, end.chunks_retried) == ("completed", 3, 0, 1)
    assert sorted(got) == ["A", "B", "C"]


@pytest.mark.slow
def test_the_same_jobs_on_ray(tmp_path):
    pytest.importorskip("ray")
    from ms_flow.engine import RayExecutor

    # Ray's workers import what they run: nothing from this module, which only pytest can find.
    with Engine(cpus=1) as engine:  # a job on Ray spends none of the engine's own CPUs
        engine.register("ray", RayExecutor(num_cpus=4, names={socket.gethostname(): "here"}))
        got = []
        job = engine.submit("ray", workers.row, [{"idx": i} for i in range(6)], cpu=2,
                            on_result=lambda key, result: got.append(result["idx"]))
        end = engine.wait(job, 120)
        assert (end.status, end.chunks_done, sorted(got)) == ("completed", 6, list(range(6)))
        once = {"path": str(tmp_path / "tries"), "fails": 1}
        failed = engine.wait(engine.submit("ray", workers.flaky, [once]), 60)
        assert failed.status == "failed" and "not yet" in failed.error
        shared = engine.wait(engine.submit("ray", list, ["a", "b", "c", "d"], batch=2, batched=True), 60)
        assert (shared.status, shared.chunks_done) == ("completed", 4)
        dead = engine.wait(engine.submit("ray", workers.die_on_7, [{"idx": i} for i in range(12)]), 120)
        assert (dead.status, dead.chunks_done, dead.chunks_failed) == ("completed_with_errors", 11, 1)
        assert "worker process died" in dead.error

        # a chunk that hangs is cut at the limit; the ones that fell with it are not charged
        naps = [{"idx": i, "s": 60 if i == 5 else 0.2} for i in range(12)]
        cut = engine.wait(engine.submit("ray", workers.nap, naps, timeout=2.0), 120)
        assert (cut.status, cut.chunks_done, cut.chunks_failed, cut.chunks_retried) == ("completed_with_errors", 11, 1, 0)
        assert "timed out" in cut.error

        # what a running chunk says of itself comes back from the nodes
        held = engine.submit("ray", workers.half_then_held, [{"idx": i, "gate": str(tmp_path / "gate")} for i in range(2)])
        deadline = time.monotonic() + 30
        while (snap := engine.status(held)).progress != 0.5:
            assert time.monotonic() < deadline, snap
            time.sleep(0.05)
        tasks = engine.tasks(held)  # and task by task, with the machine each one runs on
        assert [(task.progress, task.host) for task in tasks] == [(0.5, "here")] * 2
        (tmp_path / "gate").touch()
        assert engine.wait(held, 30).progress == 1.0


def test_a_label_names_the_chunks_of_a_job_where_they_are_shown():
    gate = threading.Event()

    def names(label, payloads=({"engine": "solver", "pairs": [{"anchor": 1, "guest": 2}]},)):
        job_id = engine.submit("thread", lambda payload: gate.wait(30), list(payloads), label=label)
        deadline = time.monotonic() + 30
        while not (tasks := engine.tasks(job_id)):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        return [task.input for task in tasks]

    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(8))
        try:
            assert names("{engine}-R{pairs[0][anchor]}-L{pairs[0][guest]}") == ["solver-R1-L2"]  # a template
            assert names(lambda payload: f"{len(payload['pairs'])} pairs") == ["1 pairs"]  # or a function
            assert names("chunk {}", [7]) == ["chunk 7"]  # a payload that is not a dict fills the template whole
            assert names("{nothing}") == names(None)  # one that does not fit: the short repr, as without it
        finally:
            gate.set()


@pytest.mark.slow
def test_a_ray_made_from_a_thread_that_ends_goes_on_running():
    pytest.importorskip("ray")
    from ms_flow.engine import RayExecutor

    made = []
    with Engine(cpus=2) as engine:
        maker = threading.Thread(target=lambda: made.append(RayExecutor(num_cpus=2)))
        maker.start()
        maker.join()
        engine.register("ray", made[0])
        time.sleep(12)  # what Ray started dies some seconds after the thread that started it
        ended = engine.wait(engine.submit("ray", workers.row, [{"idx": i} for i in range(4)]), 60)
    assert (ended.status, ended.chunks_done) == ("completed", 4)


def test_each_chunk_has_a_byte_that_says_where_it_is():
    from ms_flow.engine.engine import DONE_CHUNK, FAILED_CHUNK, RUNNING_CHUNK

    gate = threading.Event()
    source_gate = threading.Event()

    def source():
        yield from range(6)
        source_gate.wait(30)

    def run(payload):
        if payload == 2:
            raise ValueError("no")
        if payload > 2:
            gate.wait(30)
        return payload

    with Engine(cpus=8, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(8))
        job_id = engine.submit("thread", run, source(), total=3)
        want = bytes([DONE_CHUNK, DONE_CHUNK, FAILED_CHUNK] + [RUNNING_CHUNK] * 3)
        deadline = time.monotonic() + 30
        try:
            while engine.chunk_states(job_id) != want:
                assert time.monotonic() < deadline, engine.chunk_states(job_id)
                time.sleep(0.01)
            assert engine.status(job_id).chunks_total == len(want)
        finally:
            source_gate.set()
            gate.set()
        assert engine.wait(job_id, 30).chunks_done == 5
        assert engine.chunk_states(job_id) is None  # an ended job keeps only its counts


def test_a_chunk_computed_waits_as_delivering_and_counts_in_the_progress():
    from ms_flow.engine.engine import DELIVERING_CHUNK

    gate = threading.Event()
    with Engine(cpus=4, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(4))
        job_id = engine.submit("thread", _boom_on_3, [1, 2], on_result=lambda key, result: gate.wait(30))
        deadline = time.monotonic() + 30
        try:
            while engine.chunk_states(job_id) != bytes([DELIVERING_CHUNK] * 2):
                assert time.monotonic() < deadline, engine.chunk_states(job_id)
                time.sleep(0.01)
            snap = engine.status(job_id)
            assert (snap.chunks_done, snap.progress) == (0, 1.0)  # computed, not delivered: not done yet
        finally:
            gate.set()
        assert engine.wait(job_id, 30).chunks_done == 2


@pytest.mark.slow
def test_a_ray_says_where_each_machine_tells_what_it_uses():
    pytest.importorskip("ray")
    from ms_flow.engine import RayExecutor, read_metrics

    ray = RayExecutor(num_cpus=1)
    try:
        urls = ray.nodes()
        assert list(urls) == ["local"]
        limit, text = time.monotonic() + 60, ""
        while "ray_node_cpu_utilization" not in text and time.monotonic() < limit:  # the agent samples every few seconds
            time.sleep(1)
            try:
                text = read_metrics(urls["local"], timeout=5)
            except OSError:
                pass
        assert "ray_node_mem_total" in text
    finally:
        ray.shutdown()


def test_a_job_says_which_jobs_it_comes_after_once_they_ended(tmp_path):
    with Engine(cpus=2, mem_mb=0) as engine:
        engine.register("thread", ThreadExecutor(2))
        engine.attach("j", tmp_path / "j.db")
        a = engine.submit("thread", _boom_on_3, [1], journal="j", key="a")
        b = engine.submit("thread", _boom_on_3, [1], journal="j", key="b", after=[a, a])
        assert engine.wait(b, 30).after == ("a",) and engine.status(a).after == ()


@pytest.mark.parametrize("gpu_on", ["job", "chunk"])
def test_a_gpu_job_reads_ahead_for_the_gpu_not_every_worker(gpu_on):
    gate = threading.Event()
    payloads = [{"n": i, "_gpu_required": 1} for i in range(200)] if gpu_on == "chunk" else range(200)
    with Engine(cpus=16, gpus=1, mem_mb=1000) as engine:
        engine.register("thread", ThreadExecutor(16, uses_tokens=True))
        job_id = engine.submit("thread", lambda _: gate.wait(30), payloads, gpu=int(gpu_on == "job"))
        time.sleep(0.5)
        job = engine._jobs[job_id]
        assert (job.lanes, job.window) == (1, 2) and len(job.ready) <= 2  # was 32 chunks: 16 workers + 16
        gate.set()
        assert engine.wait(job_id, 30).status == "completed"
