"""The engine: one object inside the application process that runs jobs of chunks.

The state lives in memory and belongs to the loop thread alone. Everything else reaches
it through one queue: callers leave orders, executors leave finished chunks, the delivery
thread leaves confirmations. The loop only moves state and tokens and decides what is
dispatched next. User code runs elsewhere: the source of chunks on a feeder thread per
job, the callbacks on the delivery thread, the disk on the writer thread of each journal.
"""
from __future__ import annotations

import functools
import hashlib
import heapq
import itertools
import json
import logging
import os
import pickle
import platform
import queue
import reprlib
import socket
import subprocess
import threading
import time
import traceback
import uuid
from collections import deque
from dataclasses import dataclass
from pathlib import Path

from .executors import DONE, ERROR, LOST
from .journal import INTERRUPTED, RESUMABLE, Journal, own
from .tokens import Tokens, memory_budget_mb, usable_cpus

log = logging.getLogger(__name__)
_REOPEN = "close the project and open it again once the disk has room or is reachable"

WAITING = "waiting"  # for the jobs it was submitted after
RUNNING = "running"
COMPLETED = "completed"
COMPLETED_WITH_ERRORS = "completed_with_errors"
FAILED = "failed"
CANCELED = "canceled"
# What `Engine.chunk_states` says of each chunk, one byte each. DELIVERING_CHUNK: computed, its
# result on the way to the job's callback (where an app writes it); last, so 0-3 keep their meaning.
PENDING_CHUNK, RUNNING_CHUNK, DONE_CHUNK, FAILED_CHUNK, DELIVERING_CHUNK = range(5)

_PER_CHUNK = ("_cpu_required", "_gpu_required", "_mem_mb")  # in the order of a cost
# Chunks shorter than a task should last share one, as many as it takes to fill it and at most
# _PACK_MAX. A task lasts _TRIPS times what handing it out and back costs on its executor
# (measured: the trip less what the worker says it ran), so that cost stays near 1 %; never
# under _TASK_SECONDS, which is that for a local process (~1 ms a task with every core busy).
# ponytail: _PACK_MAX also caps a remote executor's packs; raise it if its trips stay above 1 %.
_TASK_SECONDS, _TRIPS, _PACK_MAX = 0.1, 100, 64
_HEADROOM = 16  # the most tasks a default window holds beyond one per worker


def default_window(capacity: int, pack: int = 1) -> int:
    """Chunks a window holds when the caller sets none: two tasks per worker on a small executor,
    toward one on a big one (`capacity + min(capacity, 16)` tasks), so a cluster does not read
    twice its workers ahead into the engine's memory. Each task is `pack` chunks."""
    capacity = max(1, int(capacity))
    return (capacity + min(capacity, _HEADROOM)) * max(1, int(pack))
# Autobatch: one task of the job's size, then of twice and _STEPS times it; the size kept gets
# through _SHARE of the most any size could.
_SHARE, _STEPS = 0.95, 3
_REMEMBERED = 1000  # ended jobs whose last snapshot the engine still answers for
_DELIVER_MAX = 256  # results of a job that reach its callback in one go
# A job's results that arrive one by one wait this long for more of their own (a callback with a
# fixed cost, a commit, then pays it once for several), unless `_held_most` wait or nothing else
# of the job runs (its last results are not held). Only while more keep coming: a job whose
# results stop for `_DELIVER_QUIET` gets what came (a few tasks ending together are not kept).
_DELIVER_WAIT, _DELIVER_QUIET = 1.0, 0.2
# A job whose callback is slow (a commit that rewrites an index) gets its results in fewer, larger
# groups: they wait at least its last call / _WRITE_SHARE, so writing takes at most this share of
# the delivery thread. A cheap callback (most) never waits longer than above.
_WRITE_SHARE = 0.1
_NOTHING = object()


def _held_most(job) -> int:
    """Results of a job held at most: half of what its window leaves past the tasks it runs at
    once, so a group being written plus the one gathering behind it never keep a worker idle."""
    return max((job.window - job.lanes) // 2, 1)
_RECOUNT = 30.0  # seconds between two counts of what a source has left
_GPU_QUERY = ["nvidia-smi", "--query-gpu=utilization.gpu,memory.used", "--format=csv,noheader,nounits"]
_READ_EVERY = 2.0  # seconds between two reads of the machine while jobs hold its CPUs or GPUs


_brief = reprlib.Repr()  # a payload as a failed chunk is told apart: short whatever its size
_brief.maxstring = _brief.maxother = 80
_brief.maxdict = 8


def _called(job, payload) -> str:
    """What a chunk goes by where it is shown: the `label` of its job, or a short repr of it."""
    label = job.label
    if label is not None:
        try:
            if callable(label):
                return str(label(payload))
            return label.format_map(payload) if isinstance(payload, dict) else label.format(payload)
        except Exception:  # a label that does not fit a payload must not hide the chunk, or stop the job
            pass
    return _brief.repr(payload)


def content_key(payload) -> bytes:
    """16 bytes that identify a chunk by what it carries, the same in every run.

    Equal keys mean equal payloads. The reverse is not promised: a payload that is not data
    (see `_canonical`) is keyed by its pickle, and one built another way (a set) gets another
    key, so on resume it is repeated, never skipped.
    """
    try:
        data = json.dumps(_canonical(payload), sort_keys=True, separators=(",", ":")).encode()
    except Exception:  # not data, or a model that does not dump
        try:
            data = pickle.dumps(payload, protocol=4)
        except Exception:
            return uuid.uuid4().bytes  # nothing to recognise it by in another run
    return hashlib.blake2b(data, digest_size=16).digest()


def _canonical(value):
    """`value` as JSON with its types told apart, or a `TypeError`: the same text in every
    process, where a pickle is not (the order of a set of strings changes with each one)."""
    if value is None or type(value) in (bool, int, float, str):
        return value
    if isinstance(value, str):  # File, Dir
        return {"$" + type(value).__name__: str.__str__(value)}
    if type(value) in (list, tuple):
        items = [_canonical(item) for item in value]
        return items if type(value) is list else {"$tuple": items}
    if type(value) is dict and all(type(key) is str for key in value):
        return {key: _canonical(item) for key, item in value.items()}
    if hasattr(value, "model_dump"):
        return {"$" + type(value).__qualname__: _canonical(value.model_dump(mode="json"))}
    raise TypeError(type(value).__name__)


@dataclass(frozen=True, slots=True)
class JobSnapshot:
    id: int | None  # None for one read from a journal that this engine did not run
    name: str
    status: str
    chunks_total: int | None  # unknown until the source of chunks is exhausted
    chunks_done: int
    chunks_failed: int
    chunks_inflight: int
    error: str | None
    peak_mem_mb: int
    started_at: float
    finished_at: float | None
    key: str | None  # what the job is called in its journal; submitting it again continues it
    chunks_retried: int  # attempts beyond the first, over all its chunks
    progress: float | None  # 0 to 1, with how far the running chunks are; None while the total is unknown
    # `chunks_inflight` counts every chunk taken and not yet settled: the ones running, the ones a
    # task carries along with them, and the ones done whose result is still being written. What
    # runs right now is `tasks_running` (one worker each), on `cpu_used` CPUs of the engine's tokens.
    tasks_running: int = 0
    cpu_used: int = 0
    executor: str | None = None  # the name it was submitted to; None for one recorded without it
    # What it used, kept in the journal once it ends: `cpu_s` and `gpu_s` (CPUs and GPUs held times
    # the seconds held), `peak_cpu`, `peak_gpu`, `peak_mem_mb`. Run on this machine, also what the
    # machine did meanwhile, shared out among the jobs by what each held: `busy_s` (seconds of
    # busy cores), `vram_mb` (peak) and `gpu_util` (mean % of the cards); else None. A campaign's
    # job in a queue also has `queue`, what the queue's accounting says it used there (`read_usage`).
    # `ran_on` says with what it ran: machine, Python, ms_flow and its task's package (`ran_on`).
    usage: dict | None = None
    # While it runs and the other machine it waits for does not answer: since when, and what was
    # said. It goes on by itself once that machine answers (or sooner, with its executor's `reconnect`).
    unreachable: str | None = None
    # While it runs, what its source says it is at, in a line (a campaign: sending its files,
    # waiting in the queue, how far it is over there); else None.
    note: str | None = None
    # Canceled, and waiting for its other machine to stop it there before it counts as canceled.
    canceling: bool = False
    # Every step its source went through, `(time, line)`, quick ones too, kept once it ends.
    steps: tuple = ()
    # What its job asks of a queue (a campaign's): `nodes`, `cpus` (each node), `gpus`, `memory_gb`,
    # those it sets; else None.
    asked: dict | None = None
    # The keys of the jobs it was submitted after (`after`), for a monitor to draw it under them.
    after: tuple = ()
    # What each of its tasks does, in order, as its task says (`task(steps=...)`), for a monitor.
    task_steps: tuple = ()
    # How many chunks a task carries now, and the seconds a chunk took in the tasks that ended, a
    # moving average (what the worker ran, without the trip to it); None until one ended.
    chunks_per_task: int = 1
    chunk_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    """A task that is with its executor: one chunk, or the several that share it."""

    input: str  # the label of its chunk, or a short repr of it; of the first one when it carries several
    chunks: int
    attempt: int
    seconds: float  # since it was handed to the executor
    progress: float | None  # 0 to 1; None for a task that is not watched
    host: str | None = None  # the machine it runs on, where its executor has several; else None


class _Job:
    __slots__ = ("id", "name", "slot", "fn", "cost", "window", "lanes", "narrowed", "max_cpu", "priority", "on_finish", "finishing",
                 "on_result", "on_results", "on_error", "on_terminal", "status", "total", "done", "failed", "open",
                 "delivering", "flying", "cpu_used", "seq", "ready", "room", "hungry", "fed_all", "fatal", "error",
                 "peak_mem_mb", "started_at", "finished_at", "finished", "journal", "n", "uid", "spec",
                 "skip", "after", "came_after", "chunks", "pace", "pack", "elastic", "retries", "retry_wait", "timeout",
                 "retried", "batch", "batched", "auto", "source", "fine", "needs", "key", "label", "thread",
                 "states", "executor", "usage", "held", "far", "canceling", "node_resources", "mean", "does",
                 "write_cost", "max_consecutive_failures", "consecutive_failures", "here")

    def used(self) -> dict:
        """`usage` up to now, with what it holds at this moment counted until now."""
        cpu, gpu, since, _ = self.held
        span = time.monotonic() - since
        usage = dict(self.usage, peak_mem_mb=self.peak_mem_mb)
        usage["cpu_s"] += cpu * span
        usage["gpu_s"] += gpu * span
        queue = getattr(self.far, "queue_usage", None)  # a campaign's job in a queue: what its accounting says
        if queue:
            usage["queue"] = dict(queue)
        # ponytail: a job on Ray says what the machine that runs the engine has, not each node
        usage["ran_on"] = getattr(self.far, "ran_on", None) or ran_on(getattr(self.fn, "__module__", "") or "")
        return usage

    def snapshot(self) -> JobSnapshot:
        total, progress = self.total, None
        if total is not None:
            # Chunks computed and on their way to the callback count, so a task that ended does
            # not step the progress back before its results land.
            running = sum(self.slot.impl.progress(self.id).values()) if self.slot.tells and self.flying else 0
            delivering = self.delivering if self.status == RUNNING else 0
            progress = min(1.0, (self.done + self.failed + delivering + running) / total) if total else 1.0
        return JobSnapshot(self.id, self.name, self.status, total, self.done, self.failed, self.open,
                           self.error, self.peak_mem_mb, self.started_at, self.finished_at, self.uid,
                           self.retried, progress, len(self.flying), self.cpu_used, self.executor, self.used(),
                           None if self.finished_at else getattr(self.far, "unreachable", None),
                           None if self.finished_at else getattr(self.far, "note", None),
                           bool(self.canceling) and not self.finished_at, tuple(getattr(self.far, "steps", ())),
                           getattr(self.far, "asked", None) or None, self.came_after,
                           self.does, self.pack, self.mean)


@functools.cache
def ran_on(*modules: str) -> dict:
    """What a job ran with, for its provenance: this machine, its Python, ms_flow's version, and
    the version of the distribution each of `modules` (its tasks' modules) comes from."""
    from importlib.metadata import version

    def of(name: str) -> str:
        try:
            return version(name)
        except Exception:  # not installed as a distribution (a script, a source tree)
            return ""

    # ponytail: the distribution named as the top module (ms_flow, an app...); one named
    # otherwise (sklearn of scikit-learn) reads as "". packages_distributions() takes ~1 s.
    packages = {top: of(top) for top in {module.partition(".")[0] for module in modules} if top}
    return {"host": socket.gethostname(), "python": platform.python_version(), "platform": platform.platform(),
            "ms_flow": of("ms_flow"), "packages": packages}


def _busy_seconds() -> float | None:
    """Seconds this machine's cores have been busy, all of them added, since it started:
    `/proc/stat`, else psutil (macOS). None when neither is there."""
    try:
        with open("/proc/stat") as stat:
            ticks = [int(v) for v in stat.readline().split()[1:8]]
        return (sum(ticks) - ticks[3] - ticks[4]) / os.sysconf("SC_CLK_TCK")  # idle and iowait are not busy
    except (OSError, ValueError, IndexError):
        pass
    try:
        import psutil
    except ImportError:
        return None
    times = psutil.cpu_times()
    return sum(times) - times.idle


def _room(slot: _Slot, needs) -> bool:
    """An executor that says its `total` (Ray: the cluster) has room for `needs` beside what its
    tasks asked for: one it has no room for waits in its queue, counted as running all the while.
    The caller lets a task through when the executor runs nothing, a need larger than the whole
    included, for the executor to judge."""
    # Aggregate room is a dispatch hint. Node fit is checked separately.
    total = getattr(slot.impl, "total", None)
    return total is None or all(h + n <= t for h, n, t in zip(slot.held, needs, total) if n)


def _at_once(slot: _Slot, needs, tokens=None) -> int:
    """How many tasks of `needs` the executor runs side by side: on Ray two GPUs run two GPU tasks,
    however many CPUs the cluster has; on an executor of the engine's `tokens`, as many as they hold."""
    total, most = getattr(slot.impl, "total", None) or tokens, slot.impl.capacity
    for n, t in zip(needs, total or ()):
        if n:
            most = min(most, int(t // n))
    return max(1, most)


def _node_fit_error(executor, needs, nodes) -> str | None:
    if nodes is None or any(all(limit is None or need <= limit for need, limit in zip(needs, node))
                            for node in nodes):
        return None
    return (f"Task needs (CPU, GPU, MiB)={needs}, but no single node of executor {executor!r} "
            f"can fit it. Node capacities: {sorted(set(nodes), key=repr)}.")


def _take(slot: _Slot, needs, sign: int) -> None:
    if getattr(slot.impl, "total", None) is not None:
        slot.held = [h + sign * n for h, n in zip(slot.held, needs)]


def _hold(job: _Job, needs, sign: int) -> None:
    """From now `job` holds the CPUs and GPUs of `needs` more (`sign` 1) or fewer (-1): what it
    held until now goes into its usage."""
    cpu, gpu, since, reads = job.held
    now = time.monotonic()
    job.usage["cpu_s"] += cpu * (now - since)
    job.usage["gpu_s"] += gpu * (now - since)
    cpu, gpu = cpu + sign * needs[0], gpu + sign * needs[1]
    job.held = [cpu, gpu, now, reads]
    job.usage["peak_cpu"] = max(job.usage["peak_cpu"], cpu)
    job.usage["peak_gpu"] = max(job.usage["peak_gpu"], gpu)


class _Autobatch:
    """How many chunks go to each task of a job, worked out from how long its tasks take.

    Nearly anything run in tasks takes a fixed time per task (a program that starts, maps to
    build, a trip to another machine) and a time per chunk: t(n) = a + b·n, so a task of n gets
    through n / (a + b·n) chunks a second, a rectangular hyperbola that nears 1/b and never gets
    there. One task of each size is timed: the job's `start` (its guess of a good size; the
    floor otherwise), then twice and three times it, each only if it would end under `seconds`
    (0: no limit) and the ceiling. a and b come from the sizes each worker took (two cards of
    different speed are two lines), and the size kept is one for all of them: the smallest
    whose chunks a second, summed over the workers, reach `_SHARE` of the most (19·a/b for 95 %
    with one), never under `start`. Past it a bigger task gains little and only makes the end
    of the job wait longer on the last ones. Nothing here knows what a chunk is. No task is
    ever stopped for taking long: one past `seconds` shrinks the ones that follow, and a lost
    task (its worker died: out of memory, say) halves them.
    """

    # ponytail: one fit from the sizes timed, then frozen; a refit as the job goes if work drifts.
    __slots__ = ("floor", "start", "size", "ceiling", "seconds", "points", "settled")

    def __init__(self, floor: int, ceiling: int = 0, seconds: float = 0, start: int = 0):
        self.floor = max(1, int(floor))
        self.ceiling = self._fit(ceiling) if ceiling else 0
        self.size = self.start = min(self._fit(start or self.floor), self.ceiling or start or self.floor)
        self.seconds = float(seconds or 0)
        self.points, self.settled = {}, False  # by worker: (n, seconds) of its tasks

    def _fit(self, n: float) -> int:
        """`n` down to whole floors, and never under one: the floor is the job's unit."""
        return self.floor * max(1, int(n // self.floor))

    def _keep(self, n: float) -> None:
        if self.ceiling:
            n = min(n, self.ceiling)
        self.size, self.settled = self._fit(n), True

    def seen(self, n: int, took: float, where: str = "") -> None:
        """A task of `n` chunks ended in `took` seconds on `where` (a worker: host and cards)."""
        took = max(took, 1e-6)
        known = self.points.setdefault(where, [])
        known.append((n, took))
        if self.seconds and took > self.seconds:  # it ran on; the next ones are made to fit
            self._keep(min(self.size, n * self.seconds / took))
            return
        if self.settled or n != self.size:
            return  # a tail task, or one sent before the size changed
        bigger = n + self.start
        line = _line(known)
        # how long it would take: along the line once two sizes are known, else in proportion
        foretold = line[0] + line[1] * bigger if line and line[1] > 0 else took * bigger / n
        if bigger <= _STEPS * self.start and bigger <= (self.ceiling or bigger) and not (
                self.seconds and foretold > self.seconds):
            self.size = bigger
        else:
            self._keep(self._target())

    def _target(self) -> float:
        """The smallest size whose chunks a second, summed over the workers' lines, reach
        `_SHARE` of the most; as big as allowed when one gets no dearer with more chunks."""
        lines = [line for line in map(_line, self.points.values()) if line]
        largest = max(n for points in self.points.values() for n, _ in points)
        if not lines:
            return self.size
        if any(per <= 0 for _, per in lines):
            return self.ceiling or largest
        lines = [(max(fixed, 0.0), per) for fixed, per in lines]
        if not any(fixed for fixed, _ in lines):  # nothing to spread: the job's size is as good as any
            return self.start
        most = sum(1 / per for _, per in lines)
        far = max(fixed / per for fixed, per in lines) * _SHARE / (1 - _SHARE)  # each one's 95 % is there
        if self.seconds:
            far = min(far, min((self.seconds - fixed) / per for fixed, per in lines))
        n = self.start
        while n < far and sum(n / (fixed + per * n) for fixed, per in lines) < _SHARE * most:
            n += self.floor
        return max(self.start, min(n, far))

    def lost(self) -> None:
        """A task's worker died: whatever the cause, a smaller task is the safer one."""
        self._keep(self.size / 2)


def _line(points):
    """(a, b) of the line t = a + b·n through `points` (seconds a task, a chunk); None with one size."""
    count = len(points)
    mean_n = sum(n for n, _ in points) / count
    mean_t = sum(t for _, t in points) / count
    spread = sum((n - mean_n) ** 2 for n, _ in points)
    if not spread:
        return None
    per = sum((n - mean_n) * (t - mean_t) for n, t in points) / spread
    return mean_t - per * mean_n, per


def _told(used: dict) -> str:
    """What a task used, for the log."""
    return f"cpu {used['cpu']:.1f}, ram {used.get('mb', 0)} MB peak" if "cpu" in used else "?"


class _Chunk:
    """A chunk between dispatch and its result being delivered. Finished ones are only counted."""

    __slots__ = ("job", "key", "payload", "cost", "needs", "handle", "alone", "pack", "started", "attempt",
                 "doomed", "spared", "n")

    def __init__(self, job: _Job, key, payload, cost, needs, n: int = 0):
        # `needs`: the (cpu, gpu, mem_mb) the chunk asks for. `cost`: the same, when this engine's
        # tokens are the ones that pay it, else None.
        self.job, self.key, self.payload, self.cost, self.needs = job, key, payload, cost, needs
        self.handle, self.alone, self.pack = None, False, None  # `pack`: the chunks sharing its task
        self.attempt = 1
        self.doomed = None  # why the engine is stopping it, when it is
        self.spared = False  # running on an executor the engine is stopping for another chunk's sake
        self.n = n  # its place in `job.states`


class _Slot:
    """A registered executor and what the loop tracks about it."""

    __slots__ = ("impl", "inflight", "suspects", "isolating", "packs", "kills", "killing", "tells", "costs",
                 "outlives", "threads", "watches_all", "places", "held", "trip")

    def __init__(self, impl):
        self.impl, self.inflight, self.suspects, self.isolating = impl, 0, deque(), False
        self.packs, self.kills, self.killing = hasattr(impl, "submit_many"), hasattr(impl, "kill"), False
        self.tells, self.costs = hasattr(impl, "progress"), getattr(impl, "wants_cost", False)
        self.outlives, self.threads = getattr(impl, "outlives", False), getattr(impl, "threads", False)
        self.watches_all = getattr(impl, "watches_all", False)
        self.trip = 0.0  # seconds a task spends going to its worker and back, as last seen
        self.places = hasattr(impl, "hosts")
        self.held = [0, 0, 0]  # (cpu, gpu, mem_mb) its tasks asked for, where it says its `total`


class Engine:
    def __init__(self, cpus: int | None = None, gpus: int = 0, mem_mb: int | None = None, state_dir=None):
        """`mem_mb` is the memory budget for chunks; by default physical RAM minus a reserve.

        With `state_dir`, this is the one engine that shares out the local machine: it owns
        `engine.lock` there, and a second process gets `Busy` instead of the same CPUs.
        """
        self._lock = own(Path(state_dir) / "engine.lock") if state_dir is not None else None
        self.tokens = Tokens(cpus or usable_cpus(), gpus,
                             memory_budget_mb() if mem_mb is None else mem_mb)
        self._executors: dict[str, _Slot] = {}
        self._journals: dict[str, Journal] = {}
        self._jobs: dict[int, _Job] = {}  # the ones that have not ended
        self._ended: dict[int, JobSnapshot] = {}  # the last _REMEMBERED that have, oldest first
        self._active: list[_Job] = []  # running jobs, by priority and then arrival
        self._waiting: list[_Job] = []
        self._ids = itertools.count(1)
        self._timers: list = []  # (when, tie-break, fn, args), a heap; the loop's own
        self._ticks = itertools.count()
        self._events: queue.SimpleQueue = queue.SimpleQueue()  # into the loop
        self._deliveries: queue.SimpleQueue = queue.SimpleQueue()  # user callbacks, out of the loop
        self._closed = False
        self._local, self._reader = 0, None  # chunks in flight on this machine's tokens; who reads the machine
        self._threads = [threading.Thread(target=self._loop, name="msflow-engine", daemon=True),
                         threading.Thread(target=self._deliver, name="msflow-delivery", daemon=True)]
        for thread in self._threads:
            thread.start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --- Callers ----------------------------------------------------------------------

    def register(self, name: str, executor) -> None:
        """Add an executor (see `executors` for the contract), in the place of the one that had
        the name: see `unregister`."""
        self.unregister(name)
        executor.bind(self._chunk_done)
        if hasattr(executor, "bind_parts"):
            executor.bind_parts(self._part_done)
        self._executors = {**self._executors, name: _Slot(executor)}  # the loop iterates the old one

    def unregister(self, name: str) -> None:
        """Shut down the executor registered as `name`, if there is one.

        Raises `ValueError` while a job submitted to it has not ended: an executor changes
        between jobs, never under one.
        """
        slot = self._executors.get(name)
        if slot is None:
            return
        # ponytail: whoever changes executors is whoever submits; a submit from another thread
        # at this very moment could still land on the one going away.
        if any(job.slot is slot for job in list(self._jobs.values())):
            raise ValueError(f"executor {name!r} has jobs that have not ended")
        self._executors = {key: kept for key, kept in self._executors.items() if key != name}
        slot.impl.shutdown()

    def executor(self, name: str):
        """The executor registered as `name`."""
        return self._executors[name].impl

    def executor_node_resources(self, name: str, *, resources=None, key=None) -> tuple | None:
        """Total (CPU, GPU, MiB) per node, before subtracting running tasks.

        An unknown resource is None. An executor with unknown topology returns None.
        `resources` can override the requests of a queue, as in Flow.submit.
        """
        executor = self.executor(name)
        if hasattr(executor, "node_resources"):
            return executor.node_resources(resources=resources, key=key)
        return (self.tokens.total,) if executor.uses_tokens else None

    def attach(self, name: str, path) -> None:
        """Open the journal at `path`; jobs submitted with `journal=name` are recorded in it.

        Raises `Busy` when another process owns that file.
        """
        if name in self._journals:
            raise ValueError(f"a journal is already attached as {name!r}")
        self._journals = {**self._journals, name: Journal(path)}

    def detach(self, name: str) -> None:
        """Interrupt the jobs recorded in this journal, wait until it is written and close it."""
        if self._closed:
            return
        journal = self._journals[name]
        self._journals = {k: v for k, v in self._journals.items() if k != name}
        told = threading.Event()
        self._events.put((self._on_detach, journal, told))
        told.wait()
        told.clear()
        self._events.put((told.set,))  # behind the loop taking note of what those callbacks took
        told.wait()
        journal.close()

    def submit(self, executor: str, fn, chunks, *, cpu: float = 1, gpu: float = 0, mem_mb: float = 0,
               window: int | None = None, grow_window: bool = True, max_cpu: float | None = None,
               priority: int = 0, total: int | None = None, name: str = "", journal: str | None = None, key: str | None = None,
               after=(), retries: int = 0, retry_wait: float = 1.0, timeout: float | None = None,
               max_consecutive_failures: int | None = None,
               batch: int | None = None, batched: bool = False, autobatch: bool | int | None = None,
               progress: bool | None = None, origin=None, label=None, thread: bool = False, steps=(), here: bool = False,
               on_result=None, on_results=None, on_error=None, on_finish=None, on_terminal=None) -> int:
        """Run `fn(payload)` for every payload in `chunks` on `executor`. Returns the job id.

        `cpu`, `gpu` and `mem_mb` are what one chunk needs; a dict payload may say otherwise
        for itself with `_cpu_required`, `_gpu_required` and `_mem_mb`, which `fn` never sees.
        `max_cpu` caps the job as a whole; a chunk above the cap runs alone in its job.
        `chunks` is read on its own thread. `window` is how many chunks may be between dispatch
        and delivered result, and how many more may be read ahead.
        Chunks that take well under a task's worth of time travel several to a task where the
        executor allows it; each still succeeds, fails and is recorded on its own. Left to
        itself the window grows with them, since such chunks are small by construction: it holds
        `default_window` tasks. Without `grow_window` it stays `default_window` chunks, for chunks
        heavy in memory: packs then shrink to fit it, as under a `window` the caller set.
        `batch` settles it instead: that many chunks to a task, fewer only in the last one and
        where chunks with different needs meet. With `batched`, `fn` takes the list of payloads
        of a task and returns one result for each, in order; if it raises, all of them failed.
        `autobatch` lets the executor size the tasks, in whole multiples of `batch` (the least the
        job takes to one): it times the job's size, then twice and three times it while bigger
        tasks pay, works out the fixed and the per-chunk cost, and keeps the size that gets near
        the most chunks a second for the rest of the job, never under the job's size. An int is
        that size (the job's guess of a good one; `batch` otherwise). None: as
        the executor says (its `autobatch`, with `batch_max` and `task_seconds`); a task is never
        stopped for running long, the ones after it are made to fit `task_seconds`. Without
        `batch` the unit is one.
        A chunk's key is `content_key(payload)`, or the `_key` of a dict payload.
        `on_result(key, result)`, `on_error(key, error)` and `on_terminal(snapshot)` run on
        the delivery thread, in order; a chunk counts as done once `on_result` returns.
        `on_results(pairs)` takes its place for whoever writes results somewhere: it gets every
        `(key, result)` of the job that is waiting, up to `_DELIVER_MAX`, and all of them count as
        done once it returns. When it raises, each pair is offered again alone and only the ones
        that raise again fail, so it must leave nothing behind when it raises: one transaction.
        `on_finish()` is the job's last word: called once every chunk has ended, on the delivery
        thread, before the job counts as completed and the jobs after it start. If it raises, the
        job fails with that error. A job that failed, was canceled or interrupted never gets there.
        `chunks` may know more than how to be read. With `remaining()`, how many chunks it has yet
        to give, the job has a total while it runs: counted at its first chunk and every
        `_RECOUNT` seconds after, exact once the source is read. With `open(state)`, it is called
        before the first read and what it returns (JSON) is kept with the job in its journal and
        passed back as `state` when the job continues; `state` is None the first time.
        `progress` says whether the tasks of the job are watched, for `JobSnapshot.progress` to
        count how far the running chunks are and not only the ones that ended (see
        `executors.report`). By default every task is on an executor that watches for nothing (the
        process pool); on another, a task of several chunks, and a task of one when the job has at
        most two for each worker.
        `thread` says that `fn` spends its time waiting for a program it starts, not in Python:
        an executor that keeps a worker for each task and can spare it (the process pool) runs it
        on a thread of one process it keeps for all of them, so no worker holds memory for it.
        `here` says that `fn` reads the disk of this machine as it is: on an executor whose
        workers do not all see it (a Ray over other machines), its tasks run on this machine;
        one that cannot keep them here refuses the job.
        `label` is what a chunk goes by in `tasks` and in a failure, in place of a short repr of
        its payload: a template the payload fills (`"eval-T{target}-I{item}"`, the keys of a
        dict payload) or a function `(payload)` that returns the text. It runs here, never in a
        worker, and only for a chunk that is shown.
        `steps` says what `fn` does, in order, a line each, for a monitor (`JobSnapshot.task_steps`).
        `journal` names an attached journal; without it nothing about the job reaches the disk.
        `key` is what the job is called there. Submitting an interrupted or canceled job again
        under its key continues it: the chunks it had done are recognised by their own keys and
        not run again. `discard` is how such a job is given up instead.
        `origin` is whatever whoever submits wants kept with the job there (JSON): `recorded`
        gives it back in `spec`.
        `after` is the ids of the jobs that must end first; `chunks` is not read until they do,
        and the job fails if one of them fails, is canceled or is interrupted.
        A chunk that fails runs again up to `retries` times, `retry_wait` seconds after the first
        failure and twice as long after each one that follows. Failing is raising, running past
        `timeout` seconds or killing its worker; falling with somebody else's worker is not, and
        costs the chunk nothing. `on_error` hears of a chunk only once it has failed for good.
        `max_consecutive_failures` stops the job as failed after that many settled failures
        without a successful chunk in between, after each chunk has used its retries.
        `timeout` needs an executor that can stop a running chunk; the process pool stops all
        of its chunks to stop one, and the others start again.
        """
        if self._closed:
            raise RuntimeError("engine is closed")
        if max_consecutive_failures is not None and max_consecutive_failures < 1:
            raise ValueError("max_consecutive_failures must be positive")
        slot = self._executors.get(executor)
        if slot is None:
            raise ValueError(f"unknown executor {executor!r}; registered: {sorted(self._executors)}")
        if on_result is not None and on_results is not None:
            raise ValueError("on_result or on_results, not both")
        start = 0 if autobatch is None or type(autobatch) is bool else int(autobatch)
        if autobatch is None or start:  # the executor's own `batch` (a queue's) is how it works, not a floor
            autobatch = bool(batch) and getattr(slot.impl, "autobatch", False)
        batch = batch or getattr(slot.impl, "batch", None) or (1 if autobatch else None)
        if (batch or batched) and not slot.packs:
            raise ValueError(f"executor {executor!r} takes one chunk to a task")
        if timeout is not None and not slot.kills:
            raise ValueError(f"executor {executor!r} cannot stop a running chunk, so its chunks cannot have a timeout")
        pins = here and getattr(slot.impl, "shared", True) is False
        if pins and not getattr(slot.impl, "pins_here", False):
            raise ValueError(f"executor {executor!r} does not see the disk of this machine, which the job reads")
        if pins and slot.impl.project_node() is None:
            raise ValueError(f"executor {executor!r} runs no task on this machine, and the job reads its disk")
        job = _Job()
        job.here = pins
        job.far = chunks if hasattr(type(chunks), "unreachable") else slot.impl  # what tells of another machine
        job.canceling = False
        # A source that follows another machine's work runs on a thread here, and is shown by where that is.
        job.executor = getattr(chunks, "executor", None) or executor if job.far is chunks else executor
        job.journal = job.n = job.uid = job.spec = job.skip = job.source = job.key = None
        job.retries, job.retry_wait, job.timeout, job.retried = retries, retry_wait, timeout, 0
        job.max_consecutive_failures, job.consecutive_failures = max_consecutive_failures, 0
        job.after = [self._jobs.get(job_id) or self._ended[job_id] for job_id in after]
        job.came_after = tuple(dict.fromkeys(k for dep in job.after if (k := getattr(dep, "uid", dep.key))))  # kept once they ended
        if journal is not None:
            job.journal = self._journals.get(journal)
            if job.journal is None:
                raise ValueError(f"no usable journal {journal!r}; attached: {sorted(self._journals)}")
            if job.journal.failed:
                raise ValueError(f"journal {journal!r} could not be written: {_REOPEN}")
            job.uid, job.key = key or uuid.uuid4().hex, key  # `key`: what another run can ask for it by
            job.spec = json.dumps({
                "executor": job.executor, "fn": f"{getattr(fn, '__module__', '')}:{getattr(fn, '__qualname__', repr(fn))}",
                "cpu": cpu, "gpu": gpu, "mem_mb": mem_mb, "window": window, "max_cpu": max_cpu, "priority": priority,
                "retries": retries, "retry_wait": retry_wait, "timeout": timeout, "batch": batch, "origin": origin})
        job.cost = (cpu, gpu, mem_mb) if slot.impl.uses_tokens else None
        job.needs = (cpu, gpu, mem_mb)
        if job.cost is not None and not self.tokens.ever_fits(job.cost):
            raise ValueError(f"a chunk needing (cpu, gpu, mem_mb)={job.cost} can never run: "
                             f"the engine has {self.tokens.total}")
        job.node_resources = self.executor_node_resources(executor, key=job.key) if job.cost is None else None
        if error := _node_fit_error(job.executor, job.needs, job.node_resources):
            raise ValueError(error)
        job.id, job.name, job.slot, job.fn, job.max_cpu = next(self._ids), name, slot, fn, max_cpu
        job.batch, job.batched, job.fine, job.label = batch or 0, batched, progress, label
        job.does = tuple(steps)
        job.thread = thread and slot.threads
        # Tasks it runs side by side (one GPU: one), its chunks' own needs narrow it further.
        job.lanes = _at_once(slot, job.needs, self.tokens.total if slot.impl.uses_tokens else None)
        job.window = max(window or default_window(job.lanes, batch or 1), batch or 1)
        job.narrowed = False
        job.pace, job.pack, job.elastic, job.mean = 0.0, batch or 1, window is None and grow_window, None
        job.auto = _Autobatch(batch, getattr(slot.impl, "batch_max", 0), getattr(slot.impl, "task_seconds", 0),
                              start) if autobatch else None
        if job.auto is not None:
            job.pack = job.auto.size
            if job.elastic:
                job.window = max(job.window, default_window(job.lanes, job.pack))
        job.priority, job.on_result, job.on_error, job.on_terminal = priority, on_result, on_error, on_terminal
        job.on_results, job.on_finish, job.finishing = on_results, on_finish, False
        job.write_cost = 0.0  # seconds its callback took last time (the delivery thread's alone)
        job.status, job.chunks = WAITING if job.after else RUNNING, chunks
        job.total = len(chunks) if total is None and hasattr(chunks, "__len__") else total
        job.done = job.failed = job.open = job.delivering = job.seq = job.peak_mem_mb = 0
        job.states = bytearray()  # a byte per chunk the source gave, in its order; see `chunk_states`
        if key is not None and job.journal is not None:
            resumed = job.journal.claim(key)
            if resumed is not None:
                job.n, job.skip, job.source = resumed  # `skip`: how many chunks it had done
                job.done = job.skip
                # ponytail: what it had done goes first, wherever the source has it.
                job.states = bytearray([DONE_CHUNK]) * job.skip
        job.flying, job.cpu_used, job.fatal, job.error = set(), 0, None, None
        # ponytail: a job that continues counts what this run uses, not what the earlier ones did.
        # Every key from the start: the journal's writer copies it from another thread.
        job.usage = {"cpu_s": 0.0, "gpu_s": 0.0, "peak_cpu": 0, "peak_gpu": 0, "busy_s": None, "vram_mb": None,
                     "gpu_util": None}
        job.held = [0, 0, time.monotonic(), 0]  # CPUs, GPUs, since when, reads of the cards
        job.ready, job.room, job.hungry, job.fed_all = deque(), threading.Event(), False, False
        job.started_at, job.finished_at, job.finished = time.time(), None, threading.Event()
        self._jobs[job.id] = job
        self._events.put((self._on_submit, job))
        return job.id

    def recorded(self, journal: str) -> list[dict]:
        """The jobs on record in an attached journal, oldest first, as rows of its `jobs` table."""
        return self._journals[journal].jobs()

    def discard(self, journal: str, key: str) -> None:
        """Drop the job recorded as `key`, which must not be running: what it had done is forgotten
        and the key is free again. An interrupted or canceled job keeps a row per done chunk until
        it is continued or discarded.
        """
        self._journals[journal].discard(key)

    def status(self, job_id: int) -> JobSnapshot:
        """Where the job is. An ended job is forgotten once `_REMEMBERED` others ended after it;
        what a journal recorded of it stays in `recorded()`."""
        job = self._jobs.get(job_id)
        return self._ended[job_id] if job is None else job.snapshot()

    def tasks(self, job_id: int) -> list[TaskSnapshot]:
        """The tasks of the job that are with its executor now, the oldest first: what a monitor
        unfolds under a running job. At most a window of them, and none once the job ended."""
        job = self._jobs.get(job_id)
        flying = sorted(tuple(job.flying), key=lambda chunk: chunk.started) if job is not None else ()
        told = job.slot.impl.progress(job.id) if flying and job.slot.tells else {}
        at = job.slot.impl.hosts() if flying and job.slot.places else {}
        now, tasks = time.perf_counter(), []
        for chunk in flying:
            pack, said = chunk.pack, told.get(chunk)  # `pack` once: the loop empties it as the task ends
            n = len(pack) if pack else 1
            tasks.append(TaskSnapshot(_called(job, chunk.payload), n, chunk.attempt, now - chunk.started,
                                      None if said is None else min(1.0, said / n), at.get(chunk)))
        return tasks

    def chunk_states(self, job_id: int) -> bytes | None:
        """A byte per chunk of the job, in the order its source gave them: `PENDING_CHUNK`,
        `RUNNING_CHUNK` (with its executor), `DELIVERING_CHUNK` (computed, its result on the way to
        the callback), `DONE_CHUNK` or `FAILED_CHUNK`. Chunks the source has not given yet are not there. None once the job ended."""
        job = self._jobs.get(job_id)
        return None if job is None else bytes(job.states)

    def jobs(self) -> list[JobSnapshot]:
        ended = list(self._ended.values())  # first: a job ending right now shows twice, never zero times
        return ended + [job.snapshot() for job in tuple(self._jobs.values())]

    def wait(self, job_id: int, timeout: float | None = None) -> JobSnapshot:
        """Block until the job is terminal and its callbacks have run, or `timeout` passes."""
        job = self._jobs.get(job_id)
        if job is None:
            return self._ended[job_id]
        job.finished.wait(timeout)
        return job.snapshot()

    def cancel(self, job_id: int, *, keep_dependents: bool = False) -> None:
        """Cancel the job. One whose source follows work on another machine (`stop_there`, a
        campaign) runs on, `canceling`, until that work is stopped there; canceled again
        meanwhile, it is canceled at once and what is there is left as it is.
        `keep_dependents`: the jobs that wait for it stop waiting for it and go on with what it
        delivered (they start once the others they wait for end); else they fail with it."""
        job = self._jobs.get(job_id)
        if keep_dependents and job is not None:
            self._events.put((self._on_release, job))  # queued first: handled before the stop
        stop = getattr(job.far, "stop_there", None) if job is not None and job.far is not job.slot.impl else None
        if stop is not None and not job.canceling and job.status in (RUNNING, WAITING):
            job.canceling = True

            def stopped():
                try:
                    stop()
                except Exception:  # noqa: BLE001 - said, and canceled here all the same
                    log.warning("job %s: its work on the other machine may not be stopped", job.name, exc_info=True)
                self._events.put((self._on_stop_job, job, CANCELED))

            threading.Thread(target=stopped, name=f"ms_flow-cancel-{job_id}", daemon=True).start()
        elif job is not None:
            self._events.put((self._on_stop_job, job, CANCELED))
        elif job_id not in self._ended:
            raise KeyError(job_id)

    def reconnect(self, job_id: int) -> None:
        """Ask the other machine of the job again now, not when the wait after its last miss ends.
        Nothing for a job that runs here or ended."""
        job = self._jobs.get(job_id)
        if job is None and job_id not in self._ended:
            raise KeyError(job_id)
        if job is not None and hasattr(job.far, "reconnect"):
            job.far.reconnect()

    def close(self) -> None:
        """Interrupt what is running, let pending callbacks finish and stop the executors."""
        if self._closed:
            return
        self._closed = True
        self._events.put((self._on_close,))
        self._events.put(None)
        self._threads[0].join()
        self._deliveries.put(None)
        self._threads[1].join()
        while not self._events.empty():  # what the last callbacks took, with the loop gone
            event = self._events.get()
            if event is not None and event[0] == self._on_delivered:
                event[0](*event[1:])
        for slot in self._executors.values():
            slot.impl.shutdown()
        for journal in self._journals.values():
            journal.close()
        if self._lock is not None:
            self._lock.close()

    # --- Loop thread ------------------------------------------------------------------

    def _loop(self) -> None:
        get, get_nowait, timers = self._events.get, self._events.get_nowait, self._timers
        while True:
            try:
                event = get(timeout=max(0.0, timers[0][0] - time.monotonic())) if timers else get()
            except queue.Empty:
                event = (self._on_fed,)  # nothing came: a timer is due
            while True:  # everything that is already waiting, then one dispatch pass
                if event is None:
                    return
                try:
                    event[0](*event[1:])
                except Exception:
                    log.exception("engine loop: %s failed", event[0].__name__)
                try:
                    event = get_nowait()
                except queue.Empty:
                    break
            while timers and timers[0][0] <= time.monotonic():
                _, _, fn, args = heapq.heappop(timers)
                try:
                    fn(*args)
                except Exception:
                    log.exception("engine loop: %s failed", fn.__name__)
            try:
                self._dispatch()
                for journal in self._journals.values():
                    if journal.failed is None:
                        journal.wait_if_behind()
                    else:
                        self._on_stop_jobs_of(journal, FAILED, f"the journal could not be written: {_REOPEN}\n" + journal.failed)
            except Exception:
                log.exception("engine loop: dispatch failed")

    def _on_submit(self, job: _Job) -> None:
        if job.journal is not None:
            job.journal.job_created(job)
            if job.journal not in self._journals.values():  # detached between submit() and here
                job.fatal = "the journal of this job was detached"
                return self._finish(job, FAILED)
        if job.after:
            self._waiting.append(job)
            self._on_dependency_end(job)
        else:
            self._start(job)

    def _on_release(self, job: _Job) -> None:
        """The jobs waiting for `job` no longer wait for it."""
        for other in [j for j in self._waiting if job in j.after]:
            other.after = [dep for dep in other.after if dep is not job]
            self._on_dependency_end(other)

    def _on_dependency_end(self, job: _Job) -> None:
        """Start a waiting job once every job before it ended well; fail it if one did not."""
        ended = {dep.status: dep for dep in job.after}
        for status in ended.keys() - {WAITING, RUNNING, COMPLETED, COMPLETED_WITH_ERRORS}:
            job.fatal = f"job {ended[status].id}, which this one comes after, ended as {status}"
            return self._finish(job, FAILED)
        if WAITING not in ended and RUNNING not in ended:
            self._waiting.remove(job)
            self._start(job)

    def _start(self, job: _Job) -> None:
        job.status, job.after, chunks, job.chunks = RUNNING, (), job.chunks, None
        self._active.append(job)
        self._active.sort(key=lambda j: (-j.priority, j.id))
        threading.Thread(target=self._feed, args=(job, chunks), name=f"msflow-feed-{job.id}", daemon=True).start()
        if job.timeout is not None:
            self._watch(job)

    def _later(self, seconds: float, fn, *args) -> None:
        heapq.heappush(self._timers, (time.monotonic() + seconds, next(self._ticks), fn, args))

    def _watch(self, job: _Job) -> None:
        """Stop the chunks of `job` that ran past its time limit. Runs every tenth of the limit."""
        if job.status != RUNNING:
            return
        now = time.perf_counter()
        late = [chunk for chunk in job.flying if now - chunk.started > job.timeout]
        for chunk in late:
            chunk.doomed = f"timed out: it ran for more than {job.timeout} s"
        if late:
            self._kill(job.slot)
        self._later(max(0.01, min(1.0, job.timeout / 10)), self._watch, job)

    def _kill(self, slot: _Slot) -> None:
        """Stop everything running on `slot`. What runs there for no fault of its own goes back in line."""
        for job in self._active:
            if job.slot is slot:
                for chunk in job.flying:
                    chunk.spared = chunk.doomed is None
        slot.killing = True  # nothing new starts there until all of it has come back
        slot.impl.kill()

    def _on_stop_job(self, job: _Job, status: str, fatal: str | None = None) -> None:
        # An executor that cannot kill lets its running chunks end: their tokens come back
        # then and the result is dropped.
        if job.status not in (RUNNING, WAITING):
            return
        job.fatal = fatal or job.fatal
        running = bool(job.flying)
        for chunk in tuple(job.flying):
            job.slot.impl.cancel(chunk.handle)
        self._finish(job, status)
        if running and job.slot.kills:
            self._kill(job.slot)

    def _on_stop_jobs_of(self, journal: Journal, status: str, fatal: str | None = None) -> None:
        for job in (*self._waiting, *self._active):  # waiting ones first: they are stopped, not failed
            if job.journal is journal:
                self._on_stop_job(job, status, fatal)

    def _on_detach(self, journal: Journal, told: threading.Event) -> None:
        self._on_stop_jobs_of(journal, INTERRUPTED)
        self._deliveries.put((told.set, ()))  # behind the callbacks of the jobs just stopped

    def _on_close(self) -> None:
        for job in (*self._waiting, *self._active):  # waiting ones first: they are stopped, not failed
            self._on_stop_job(job, INTERRUPTED)

    def _chunk_done(self, chunk, status, result, error, used=0) -> None:
        """What executors call. Any thread."""
        self._events.put((self._on_done, chunk, status, result, error, used))

    def _part_done(self, chunk, index, status, result, error) -> None:
        """What executors call for one chunk of a task that is still running. Any thread."""
        self._events.put((self._on_part, chunk, index, status, result, error))

    def _on_part(self, chunk: _Chunk, index: int, status: str, result, error) -> None:
        job = chunk.job
        member = chunk.pack and chunk.pack[index]
        if job.status != RUNNING or not member:
            return
        chunk.pack[index] = None  # ended: the task has nothing more to say of it
        if member is chunk:  # the task still goes by this one, so what ends, and may run again, is its twin
            member = _Chunk(job, chunk.key, chunk.payload, chunk.cost, chunk.needs, chunk.n)
            member.attempt = chunk.attempt
        self._chunk_ended(member, status, result, error)

    def _on_done(self, chunk: _Chunk, status: str, result, error, used) -> None:
        # `used`: what the task used, as `_Usage` tells it; an executor that cannot tell gives its
        # peak of memory in MB, or 0
        used = used if isinstance(used, dict) else {"mb": used or 0}
        peak_mb = used.get("mb", 0)
        job = chunk.job
        slot = job.slot
        slot.inflight -= 1
        _take(slot, chunk.needs, -1)
        if not slot.inflight:
            slot.killing = False
        if chunk.alone:
            slot.isolating = False
        job.flying.discard(chunk)
        if chunk.cost is not None:
            self.tokens.give(chunk.cost)
            job.cpu_used -= chunk.cost[0]
            self._local -= 1
        _hold(job, chunk.needs, -1)
        if job.status != RUNNING:
            return
        if peak_mb > job.peak_mem_mb:
            job.peak_mem_mb = peak_mb
        pack, chunk.pack = chunk.pack, None
        if status == DONE:  # a chunk's seconds as its worker ran them: the start-up and the trip left out
            each = used.get("seconds", time.perf_counter() - chunk.started) / (len(pack) if pack else 1)
            job.mean = each if job.mean is None else 0.8 * job.mean + 0.2 * each
        if slot.packs and status == DONE:
            # Seconds per chunk as seen from here, so with the trip to the worker and back: a
            # payload that is expensive to send is never mistaken for a short chunk.
            took = max(time.perf_counter() - chunk.started, 1e-6)
            if "seconds" in used and not used.get("fresh"):  # a worker's start-up is no trip; down at once, up warily
                trip = max(took - used["seconds"], 0.0)
                slot.trip = trip if not slot.trip or trip < slot.trip else (slot.trip + trip) / 2
            took /= len(pack) if pack else 1
            job.pace = took if took > job.pace else (job.pace + took) / 2  # slow down at once, speed up warily
            if not job.batch:
                task = max(_TASK_SECONDS, _TRIPS * slot.trip)
                job.pack = max(1, min(int(task / job.pace), _PACK_MAX))
                if job.elastic:  # never smaller: a window under what is in flight sends nothing
                    job.window = max(job.window, default_window(job.lanes, job.pack))
                else:  # a window the caller set: packs never so big that it holds under a task per worker
                    job.pack = max(1, min(job.pack, job.window // job.lanes))
            elif job.auto is not None:
                settled, was, n = job.auto.settled, job.auto.size, len(pack) if pack else 1
                job.auto.seen(n, took * n, used.get("where", ""))
                job.pack = job.auto.size
                log.info("job %s: task of %d on %s, %.1f s: %s", job.id, n, used.get("where") or "?", took * n,
                         _told(used))
                if job.elastic:  # never smaller: what is already read ahead stays readable
                    job.window = max(job.window, default_window(job.lanes, job.pack))
                if job.auto.settled and not settled:
                    log.info("job %s: %d chunks to a task (autobatch, from %d)", job.id, job.pack, job.batch)
                elif job.pack != was and not job.auto.settled:
                    log.info("job %s: next size %d (autobatch)", job.id, job.pack)
        if status == LOST and not chunk.spared and job.auto is not None:
            job.auto.lost()
            job.pack = job.auto.size
        if status == LOST and chunk.spared:  # it fell with a chunk the engine stopped
            for member in reversed(pack or (chunk,)):
                if member is not None:
                    self._requeue(member)
        elif pack is None:
            self._chunk_ended(chunk, status, result, error)
        elif status == DONE:  # the task ran: every chunk has its own outcome, unless it ended ahead
            for member, outcome in zip(pack, result):
                if member is not None:
                    self._chunk_ended(member, ERROR if outcome[1] else DONE, *outcome)
        else:  # lost, or stopped for running late: which one did it shows when each runs alone
            chunk.doomed = None
            for member in pack:
                if member is not None:
                    self._chunk_ended(member, status, None, error)

    def _chunk_ended(self, chunk: _Chunk, status: str, result, error) -> None:
        job = chunk.job
        if status == DONE:
            if job.on_result is None and job.on_results is None:
                self._settle(job, chunk.key, chunk.attempt, None, n=chunk.n)
            else:
                job.states[chunk.n] = DELIVERING_CHUNK
                job.delivering += 1
                self._deliveries.put((job, chunk.key, chunk.attempt, result, chunk.n))
        elif chunk.doomed:  # the engine stopped it: why, whatever the task raised as it went down
            self._attempt_failed(chunk, chunk.doomed)
        elif status == LOST and not chunk.alone:
            job.slot.suspects.append(chunk)  # collateral or culprit: running it alone will tell
        elif status == LOST:
            self._attempt_failed(chunk, "the worker process died while running this chunk\n" + error)
        else:
            self._attempt_failed(chunk, error or status)

    def _attempt_failed(self, chunk: _Chunk, error: str) -> None:
        job = chunk.job
        if chunk.attempt > job.retries:
            return self._settle(job, chunk.key, chunk.attempt, error, _called(job, chunk.payload), chunk.n)
        job.retried += 1
        self._later(job.retry_wait * 2 ** (chunk.attempt - 1), self._requeue, chunk)
        chunk.attempt += 1

    def _requeue(self, chunk: _Chunk) -> None:
        """Back to the head of the line, as if it had never left."""
        job = chunk.job
        if job.status == RUNNING:
            job.ready.appendleft(chunk)
            job.states[chunk.n] = PENDING_CHUNK
            job.open -= 1
            job.seq -= 1

    def _on_delivered(self, job: _Job, outcomes: list) -> None:
        """The delivery thread's confirmation: these results reached the job's callback."""
        for key, attempt, error, n in outcomes:
            self._settle(job, key, attempt, error, n=n)

    def _settle(self, job: _Job, key, attempt: int, error: str | None, label: str | None = None, n: int = 0) -> None:
        """A chunk reached its end: count it and forget it. `label` tells a failed one apart in
        the journal; there is none when its result is what could not be delivered."""
        if job.states[n] == DELIVERING_CHUNK:
            job.delivering -= 1
        if job.status != RUNNING:
            # Stopped with this result on its way to the callback. It got there: the job that
            # continues this one must not run it again.
            if error is None and job.journal is not None and job.status in RESUMABLE:
                job.done += 1
                job.states[n] = DONE_CHUNK
                job.journal.chunk_finished(job, key, attempt, None)
                if job.id in self._ended:  # announced already: what `status` says counts it too
                    self._ended[job.id] = job.snapshot()
            return
        job.open -= 1
        job.states[n] = DONE_CHUNK if error is None else FAILED_CHUNK
        if job.journal is not None:
            job.journal.chunk_finished(job, key, attempt, error, label)
        if error is None:
            job.done += 1
            job.consecutive_failures = 0
        else:
            job.failed += 1
            job.error = job.error or error
            if job.on_error is not None:
                self._deliveries.put((job.on_error, (key, error)))
            job.consecutive_failures += 1
            if job.consecutive_failures == job.max_consecutive_failures:
                reason = f"Stopped after {job.consecutive_failures} consecutive chunk failures.\n{error}"
                return self._on_stop_job(job, FAILED, reason)
        self._finish_if_over(job)

    def _finish_if_over(self, job: _Job) -> None:
        if job.fed_all and not job.ready and not job.open and not job.finishing:
            nothing_worked = job.fatal or (job.failed and not job.done)
            status = FAILED if nothing_worked else COMPLETED_WITH_ERRORS if job.failed else COMPLETED
            if status == FAILED or job.on_finish is None:
                self._finish(job, status)
            else:
                job.finishing = True
                self._deliveries.put((self._run_finish, (job, status)))

    def _run_finish(self, job: _Job, status: str) -> None:
        """On the delivery thread, behind every result of the job: its `on_finish`."""
        try:
            job.on_finish()
            error = None
        except Exception:
            error = traceback.format_exc()
        self._events.put((self._on_finished, job, status, error))

    def _on_finished(self, job: _Job, status: str, error: str | None) -> None:
        # ponytail: a job stopped while its `on_finish` runs keeps the status it was stopped
        # with, whatever `on_finish` got to do.
        if job.status == RUNNING:
            job.fatal = error
            self._finish(job, FAILED if error else status)

    def _finish(self, job: _Job, status: str) -> None:
        job.status, job.finished_at, job.chunks, job.skip = status, time.time(), None, None
        job.error = job.fatal or job.error
        job.ready.clear()
        job.room.set()  # a feeder waiting for room wakes up, sees the status and leaves
        for jobs in (self._active, self._waiting):
            if job in jobs:
                jobs.remove(job)
        for other in [j for j in self._waiting if job in j.after]:
            self._on_dependency_end(other)
        if job.journal is not None:
            job.journal.job_ended(job, forget_done=status not in RESUMABLE)
        if job.key is not None and job.slot.outlives:
            # Interrupted, it is to go on where the executor has it, for the run that asks for it again.
            job.slot.impl.ended(job.key, status == INTERRUPTED)
        self._deliveries.put((self._announce, (job,)))

    def _on_machine(self, busy_s: float, cards: list) -> None:
        """What this machine did over the last read, to the jobs that held its CPUs and GPUs: each
        gets the part of what it held."""
        local = [job for job in self._active if job.slot.impl.uses_tokens and (job.held[0] or job.held[1])]
        cpus, gpus = sum(job.held[0] for job in local), sum(job.held[1] for job in local)
        for job in local:
            usage = job.usage
            if job.held[0]:
                usage["busy_s"] = (usage["busy_s"] or 0.0) + busy_s * job.held[0] / cpus
            if job.held[1] and cards:
                job.held[3] += 1
                usage["vram_mb"] = max(usage["vram_mb"] or 0, int(sum(c[1] for c in cards) * job.held[1] / gpus))
                mean = usage["gpu_util"] or 0.0
                usage["gpu_util"] = mean + (sum(c[0] for c in cards) / len(cards) - mean) / job.held[3]

    def _read_machine(self) -> None:
        """A thread of its own: how busy this machine's CPUs and GPUs are, for the `usage` of the
        jobs holding them.

        ponytail: the whole machine, so what other programs do counts too; when jobs share it,
        each gets the part of what it holds, not what it did; and a job is counted by what it held
        at each read, so one shorter than `_READ_EVERY` may get nothing. Per process if that matters.
        """
        before, gpus = _busy_seconds(), self.tokens.total[1] > 0
        while not self._closed:
            time.sleep(_READ_EVERY)
            now = _busy_seconds()
            busy_s = now - before if self._local and now is not None and before is not None else 0.0
            before, cards = now, []
            if not self._local:
                continue
            if gpus:
                try:
                    out = subprocess.run(_GPU_QUERY, capture_output=True, text=True, timeout=10).stdout
                    cards = [[float(v) for v in line.split(",")] for line in out.splitlines() if line.strip()]
                except (OSError, ValueError, subprocess.SubprocessError):
                    gpus = False  # no nvidia-smi: no cards to tell of
            self._events.put((self._on_machine, busy_s, cards))

    def _dispatch(self) -> None:
        for slot in self._executors.values():
            if slot.suspects and not slot.inflight:
                self._retry_suspect(slot)
        # A level takes all it can, its jobs in turn, before the next one down gets what is left.
        # The turn starts at the job running fewest tasks: in arrival order, one freed CPU always
        # went to the oldest job, and a second job of the same level never got another one.
        # ponytail: strict priority, no reservation. A job whose chunks need many CPUs can wait
        # behind a stream of small ones; add ageing if that shows up.
        for _priority, level in itertools.groupby(tuple(self._active), key=lambda j: j.priority):
            level = tuple(level)
            progress = True
            while progress:
                progress = False
                for job in sorted(level, key=lambda j: j.open):  # stable: ties keep arrival order
                    if self._start_one(job):
                        progress = True

    def _start_one(self, job: _Job) -> bool:
        slot = job.slot
        if (job.open >= job.window or slot.inflight >= slot.impl.capacity or slot.suspects or slot.isolating
                or slot.killing):
            return False
        ready = job.ready
        # A batch of a set size waits until it is whole; a growing one until its current size is,
        # or its tasks come out smaller than the size being tried and that size is never judged.
        need = 1 if job.fed_all else min(job.pack, job.window) if job.auto is not None else job.batch or 1
        if len(ready) < need:
            job.hungry = True  # the feeder wakes the loop once that many are there...
            if not job.room.is_set():
                job.room.set()  # ...and may itself be waiting under a window since grown
            if len(ready) < need:  # ...unless they arrived in between
                return False
        chunk = ready[0]
        cost = chunk.cost
        if (chunk.needs != job.needs
                and (error := _node_fit_error(job.executor, chunk.needs, job.node_resources))):
            ready.popleft()
            job.seq += 1
            job.open += 1
            self._settle(job, chunk.key, 1, error, n=chunk.n)
            job.room.set()
            return True
        if slot.inflight and not _room(slot, chunk.needs):
            return False
        if cost is not None and self.tokens.ever_fits(cost) and (
                not self.tokens.fits(cost)
                or (job.max_cpu is not None and job.cpu_used and job.cpu_used + cost[0] > job.max_cpu)):
            return False
        ready.popleft()
        job.seq += 1
        job.open += 1
        if cost is None or self.tokens.ever_fits(cost):
            if job.pack > 1 or job.batched:  # the ones behind it with the same needs share its task
                pack, size = [chunk], job.pack
                if job.fed_all and (not job.batch or job.auto is not None):
                    # the tail is shared out, or the last tasks take it all and workers idle
                    share = -(-(len(ready) + 1) // _at_once(slot, chunk.needs, self.tokens.total if slot.impl.uses_tokens else None))
                    if job.batch:  # in whole floors: the least a task of the job may take
                        share = job.batch * -(-share // job.batch)
                    size = min(size, share)
                while (len(pack) < size and job.open < job.window and ready and ready[0].cost == cost
                       and ready[0].needs == chunk.needs):
                    pack.append(ready.popleft())
                    job.seq += 1
                    job.open += 1
                if len(pack) > 1 or job.batched:
                    chunk.pack = pack
            self._launch(chunk, alone=False)
        else:
            self._settle(job, chunk.key, 1, f"a chunk needing (cpu, gpu, mem_mb)={cost} can never run: "
                                         f"the engine has {self.tokens.total}", n=chunk.n)
        if 2 * len(ready) <= job.window and not job.room.is_set():
            job.room.set()  # half empty: one wake-up refills it, instead of one per chunk
        return True

    def _on_fed(self) -> None:
        """Nothing to record: the dispatch pass that follows every event picks the chunk up."""

    def _on_source_end(self, job: _Job, fatal: str | None) -> None:
        if job.status == RUNNING:
            # What a continued job had done counts whether or not the source brings it back: whoever
            # submits may well leave out what is already done.
            job.fed_all, job.fatal, job.total = True, fatal, job.seq + len(job.ready) + (job.skip or 0)
            job.skip = None
            self._finish_if_over(job)

    def _retry_suspect(self, slot: _Slot) -> None:
        # ponytail: after a worker death every chunk the pool held is rerun one at a time,
        # so the one that kills its worker again is known. Bisect if a death gets expensive.
        while slot.suspects and not slot.inflight:
            chunk = slot.suspects[0]
            job = chunk.job
            if job.status == RUNNING:
                if chunk.cost is not None and not self.tokens.fits(chunk.cost):
                    return
                slot.suspects.popleft()
                if job.batched:
                    chunk.pack = [chunk]
                self._launch(chunk, alone=True)
            else:
                slot.suspects.popleft()

    def _launch(self, chunk: _Chunk, alone: bool) -> None:
        job = chunk.job
        slot = job.slot
        if chunk.cost is not None:
            self.tokens.take(chunk.cost)
            job.cpu_used += chunk.cost[0]
            self._local += 1
            if self._reader is None:
                self._reader = threading.Thread(target=self._read_machine, name="msflow-machine", daemon=True)
                self._reader.start()
        _hold(job, chunk.needs, 1)
        _take(slot, chunk.needs, 1)
        slot.inflight += 1
        slot.isolating = chunk.alone = alone
        chunk.doomed, chunk.spared = None, False
        chunk.started = time.perf_counter()  # before it is in `flying`, which `tasks` reads from any thread
        job.flying.add(chunk)
        for member in chunk.pack or (chunk,):
            job.states[member.n] = RUNNING_CHUNK
        # Watched: every task where watching one costs nothing. Elsewhere a task of several chunks,
        # which counts them by itself, and a task of one when its job has few (or says so), where
        # how far each one is makes the difference.
        fine = job.fine
        if fine is None:
            fine = slot.watches_all or chunk.pack is not None or (
                job.total is not None and job.total <= 2 * slot.impl.capacity)
        watch = {"owner": job.id} if fine and slot.tells else {}
        if slot.costs:
            watch["cost"] = chunk.needs
        if slot.outlives:
            watch["key"], watch["keys"] = job.key, [member.key for member in chunk.pack or (chunk,)]
        if job.thread:
            watch["thread"] = True
        if job.here:
            watch["here"] = True
        try:
            if chunk.pack is None:
                chunk.handle = slot.impl.submit(job.fn, chunk.payload, chunk, **watch)
            else:  # one task, so one worker and one chunk's tokens: they run one after another
                chunk.handle = slot.impl.submit_many(job.fn, [c.payload for c in chunk.pack], chunk, job.batched,
                                                     **watch)
        except Exception:
            self._on_done(chunk, ERROR, None, "the executor refused the chunk\n" + traceback.format_exc(), 0)

    # --- Feeder threads, one per job --------------------------------------------------

    def _feed(self, job: _Job, chunks) -> None:
        try:
            seen, close = job.journal.done_before(job.n) if job.skip else (None, None)
        except Exception:
            error = "could not open the completed chunks for resume\n" + traceback.format_exc()
            self._events.put((self._on_stop_job, job, INTERRUPTED, error))
            return
        fatal = None
        try:
            ready, room = job.ready, job.room
            remaining, fresh, recount = getattr(chunks, "remaining", None), 0, 0.0
            if hasattr(chunks, "open"):
                state = chunks.open(json.loads(job.source) if job.source else None)
                job.source = None if state is None else json.dumps(state)
            for payload in chunks:
                while len(ready) >= job.window:  # at most `window` chunks read ahead
                    room.clear()
                    if len(ready) >= job.window:
                        room.wait()
                if job.status != RUNNING:
                    return
                needs, key = job.needs, None
                if type(payload) is dict and ("_key" in payload or not payload.keys().isdisjoint(_PER_CHUNK)):
                    payload = dict(payload)
                    key = payload.pop("_key", None)
                    own = [payload.pop(name, None) for name in _PER_CHUNK]
                    needs = tuple(n if o is None else o for n, o in zip(needs, own))
                    if needs != job.needs and not job.narrowed:
                        # A window read ahead for every worker when one GPU runs the tasks holds tens
                        # of times what they need, results included: sized from what runs side by side.
                        # ponytail: the first chunk's needs stand for all; mixed-needs jobs keep them.
                        job.narrowed = True
                        job.lanes = min(job.lanes, _at_once(job.slot, needs, self.tokens.total
                                                            if job.slot.impl.uses_tokens else None))
                        if job.elastic:
                            job.window = min(job.window, default_window(job.lanes, job.pack))
                cost = needs if job.cost is not None else None
                if key is None:
                    key = content_key(payload)
                if seen is not None and seen(key):  # done before the job was interrupted
                    continue
                job.states.append(PENDING_CHUNK)  # first: the loop may launch it once it is in `ready`
                ready.append(_Chunk(job, key, payload, cost, needs, len(job.states) - 1))
                if remaining is not None:
                    # First at the first chunk that is not done already: what a continued job had
                    # done is mostly what its source brings first, and counting it twice would
                    # show a total too high until the next count.
                    fresh += 1
                    if (now := time.monotonic()) >= recount:
                        job.total, recount = (job.skip or 0) + fresh + remaining(), now + _RECOUNT
                # A live map needs a cell for every chunk, even when a previous estimate was low.
                if job.total is not None and len(job.states) > job.total:
                    job.total = len(job.states)
                if job.hungry and len(ready) >= job.batch:
                    job.hungry = False
                    self._events.put((self._on_fed,))
        except Exception:
            fatal = "the source of chunks failed\n" + traceback.format_exc()
        finally:
            try:
                if close is not None:
                    close()
            except Exception:
                error = "could not close the completed chunks for resume\n" + traceback.format_exc()
                self._events.put((self._on_stop_job, job, INTERRUPTED, fatal or error))
            else:
                self._events.put((self._on_source_end, job, fatal))

    # --- Delivery thread --------------------------------------------------------------

    def _deliver(self) -> None:
        get, get_nowait, monotonic = self._deliveries.get, self._deliveries.get_nowait, time.monotonic
        held: dict[_Job, list] = {}  # results, as (job, key, attempt, result, n), waiting for more
        since: dict[_Job, float] = {}
        last: dict[_Job, float] = {}  # when the newest of them came

        def hand(job: _Job) -> None:  # one call for the callback, one event for the loop
            batch = held.pop(job)
            del since[job], last[job]
            started = monotonic()
            outcomes = self._hand_over(job, batch)
            job.write_cost = monotonic() - started
            self._events.put((self._on_delivered, job, outcomes))

        def due(job: _Job) -> float:
            at = since[job]
            return max(at + job.write_cost / _WRITE_SHARE, min(at + _DELIVER_WAIT, last[job] + _DELIVER_QUIET))

        while True:
            if held:
                try:
                    item = get(timeout=max(min(map(due, since)) - monotonic(), 0.0))
                except queue.Empty:
                    item = _NOTHING
            else:
                item = get()
            while item is not _NOTHING:  # all that is there now
                if item is None:
                    for job in tuple(held):
                        hand(job)
                    return
                if type(item[0]) is not _Job:
                    for job in tuple(held):  # a callback comes after the results ahead of it
                        hand(job)
                    fn, args = item
                    try:
                        fn(*args)
                    except Exception:
                        log.exception("job callback %r failed", fn)
                else:
                    job = item[0]
                    if job not in held:
                        held[job], since[job] = [], monotonic()
                    held[job].append(item)
                    last[job] = monotonic()
                    if len(held[job]) >= _DELIVER_MAX:
                        hand(job)
                try:
                    item = get_nowait()
                except queue.Empty:
                    item = _NOTHING
            now = monotonic()
            for job in tuple(held):
                if len(held[job]) >= _held_most(job) or now >= due(job) or not job.flying:
                    hand(job)

    @staticmethod
    def _hand_over(job: _Job, batch: list) -> list:
        """Give `batch` to the job's callback. Returns `(key, attempt, error)` for each result."""
        errors = [None] * len(batch)
        if job.on_results is None:
            for i, (_, key, _, result, _) in enumerate(batch):
                try:
                    job.on_result(key, result)
                except Exception:
                    errors[i] = traceback.format_exc()
        else:
            pairs = [(key, result) for _, key, _, result, _ in batch]
            try:
                job.on_results(pairs)
            except Exception:
                if len(pairs) == 1:
                    errors[0] = traceback.format_exc()
                else:  # which ones it cannot take shows when each goes alone
                    for i, pair in enumerate(pairs):
                        try:
                            job.on_results([pair])
                        except Exception:
                            errors[i] = traceback.format_exc()
        return [(key, attempt, error, n) for (_, key, attempt, _, n), error in zip(batch, errors)]

    def _announce(self, job: _Job) -> None:
        try:
            if job.journal is not None and job.status in RESUMABLE:
                # The results it handed over before this are noted by the loop: once they are,
                # the job that continues it under its key does not run them again.
                noted = threading.Event()
                self._events.put((noted.set,))
                while not noted.wait(0.05) and self._threads[0].is_alive():
                    pass  # a loop gone with `close` leaves them to it
            if job.journal is not None:
                job.journal.flush()  # whoever hears that the job ended finds it on disk
            if job.on_terminal is not None:
                job.on_terminal(job.snapshot())
        finally:
            # The engine lets go of the job, and with it of its function and callbacks.
            self._ended[job.id] = job.snapshot()  # before leaving `_jobs`: never in neither
            self._jobs.pop(job.id, None)
            if len(self._ended) > _REMEMBERED:
                del self._ended[next(iter(self._ended))]
            job.finished.set()
