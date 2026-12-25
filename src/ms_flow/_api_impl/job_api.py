from __future__ import annotations

import functools
import json
import os
import shutil
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

LOGIN_NODE = ("this looks like the login node of a %s cluster: what runs here on this machine shares it with "
              "every user of the cluster. Send the jobs to its queue: an executor of kind `queue` whose host is "
              "`local` submits them from here")


def _login_node() -> str:
    """The scheduler of the cluster this is the login node of (`slurm`, `sge`), or nothing.

    Slurm sets `SLURMD_NODENAME` on the node that runs a job step, so a shell of `salloc`,
    which stays on the login node with the variables of its job, is still one.
    """
    if shutil.which("sbatch") and "SLURMD_NODENAME" not in os.environ:
        return "slurm"
    if shutil.which("qsub") and "SGE_ROOT" in os.environ and "JOB_ID" not in os.environ:
        return "sge"
    return ""


def warn_login_node(log=None) -> str:
    """Warn, once for each call, when this is the login node of a cluster; nothing is refused
    for it. Returns the warning, or nothing."""
    scheduler = _login_node()
    if not scheduler:
        return ""
    import warnings

    said = LOGIN_NODE % ("Slurm" if scheduler == "slurm" else "SGE")
    warnings.warn(said, stacklevel=3)
    if log is not None:
        log.warning(said)
    return said


def _jobs_in_queue(address: str, workdir: str, scheduler: str) -> str:
    """Why the environment on the host of a queue is not to be changed now, or nothing."""
    from ms_flow.remote import RemoteExecutor

    there = RemoteExecutor(address, workdir=workdir, scheduler=scheduler)
    try:
        alive = sum(row["in_queue"] for row in there.jobs_there())
    finally:
        there.shutdown()
    return f"{alive} of its jobs are in the queue there" if alive else ""


def blocked(name: str, settings, active) -> str:
    """Why the executor kept as `name` is not to be started while those in `active` run, or nothing.

    A machine works for one executor at a time, and this process joins one Ray. The pool of
    this machine is not in the way of a Ray that takes this machine: it is put aside for it
    (see `Workspace.activate`). A queue computes nothing on its host, so it shares it.
    """
    asked = settings.executors[name]
    for other in active:
        config = settings.executors.get(other)  # `thread` is nobody's
        if other == name or config is None or "queue" in (asked.kind, config.kind):
            continue
        if asked.kind == config.kind == "ray":
            return f"one Ray at a time, and `{other}` is active"
        shared = [host for host in asked.hosts if host in config.hosts]
        if shared and config.kind == "ray":
            return f"`{shared[0]}` works for `{other}`, which is active"
    return ""


def _here(local) -> tuple[int, int, int | None]:
    """The CPUs, the GPUs and the memory in MB (None: the engine's own budget) that
    `hosts.local` gives to jobs."""
    from ms_flow.core.settings.models import gpus_here, share
    from ms_flow.engine.tokens import physical_memory_mb, usable_cpus

    return (share(local.cpus, usable_cpus(), 1), share(local.gpus, gpus_here()),
            share(local.memory_gb * 1024, physical_memory_mb(), 1024) if local.memory_gb else None)


def _spec_executor(spec: str | None) -> str | None:
    try:
        return json.loads(spec).get("executor")
    except (TypeError, ValueError, AttributeError):
        return None


def _usage(row: dict) -> dict:
    """What a recorded job used; empty for one recorded without it (a version 3 journal)."""
    try:
        return json.loads(row.get("usage") or "{}")
    except ValueError:
        return {}


def build_executor(name: str, settings, host_env=None):
    """The executor `settings.executors[name]` describes.

    A host with no environment named gets it from `host_env` (see `Workspace.host_env`).
    """
    config = settings.executors[name]
    hosts = [settings.hosts[host] for host in config.hosts]
    if config.kind == "ray":
        from ms_flow.engine import RayExecutor

        # Without `local` among its hosts this machine holds the head and runs none of its tasks.
        cpus, gpus, _ = _here(settings.hosts["local"]) if "local" in config.hosts else (0, 0, None)
        # ponytail: memory is left to Ray, which takes its share of what the machine has.
        others = [host for host in hosts if host.address]
        if not others:
            return _batching(RayExecutor(None, num_cpus=cpus, num_gpus=gpus), config)
        from ms_flow.ray_hosts import RayOverHosts

        if host_env is None and not all(host.env for host in others):
            raise ValueError(f"a host of `executors.{name}` has no `env` and nothing prepares it: see `Workspace.host_env`")
        # Nothing of a Ray started here outlives its session: nobody to ask whether it is busy.
        return _batching(RayOverHosts([host.address for host in others],
                                      [host.env or host_env(host.address, None) for host in others],
                                      limits=[(host.cpus, host.gpus, host.memory_gb) for host in others],
                                      names=[name for name in config.hosts if settings.hosts[name].address],
                                      num_cpus=cpus, num_gpus=gpus), config)
    if config.kind == "queue":
        from ms_flow.remote import TEMPLATES, RemoteExecutor
        from ms_flow.site_script import RESOURCES

        host, env = hosts[0], hosts[0].env
        if host.address and not env and host_env is not None:
            env = host_env(host.address, lambda: _jobs_in_queue(host.address, host.workdir, config.scheduler))
        return RemoteExecutor(host.address or None, workdir=host.workdir, scheduler=config.scheduler,
                              template=Path(config.template).read_text() if config.template else TEMPLATES[config.scheduler],
                              setup=config.setup, asks={"modules": config.modules,
                                                        **{field: getattr(config, field) for field in RESOURCES}},
                              runner=config.runner,
                              elements_per_job=config.elements_per_job or None, max_jobs=config.max_jobs or None,
                              poll_s=config.poll_seconds, shared=config.shared_disk, env=env,
                              keep_after=host.keep_after, grow=_grow(config), bring=config.bring_while_running)
    from ms_flow.engine import ProcessExecutor

    cpus, gpus, _ = _here(hosts[0])
    return _batching(ProcessExecutor(cpus, gpus=gpus), config)


def _batching(executor, config):
    """`executor` growing the tasks of its jobs as `config` says (see `Engine.submit(autobatch=)`)."""
    executor.autobatch, executor.batch_max, executor.task_seconds = (
        config.autobatch, config.batch_max, config.task_seconds)
    return executor


def _retake(executor, settings, name: str) -> None:
    """Give the active `executor` kept as `name` what is kept of it now that is not `guarded`: a
    queue sends its next jobs asking for it. The others hold nothing of that kind."""
    from ms_flow.remote import RemoteExecutor
    from ms_flow.site_script import RESOURCES

    if not isinstance(executor, RemoteExecutor):
        return
    config = settings.executors[name]
    executor.asks = {"modules": config.modules, **{field: getattr(config, field) for field in RESOURCES}}
    executor.script = executor.script_for()
    executor.capacity, executor.batch = config.max_jobs or sys.maxsize, config.elements_per_job or sys.maxsize
    executor.poll_s, executor.keep_after = config.poll_seconds, settings.hosts[config.hosts[0]].keep_after
    executor.bring = config.bring_while_running
    executor.grow = _grow(config)


def _grow(config) -> dict:
    """What a queue's job asks for more of, by how it ended (see `RemoteExecutor`)."""
    rules = {"OUT_OF_MEMORY": ("memory_gb", config.grow_memory), "TIMEOUT": ("time", config.grow_time)}
    return {state: {field: factor} for state, (field, factor) in rules.items() if factor > 1}


@functools.cache
def _requests() -> ThreadPoolExecutor:
    # ponytail: one pool for every workspace of the process. In process mode its threads only
    # wait on the pipe; inline they do the reading, at most this many at once.
    return ThreadPoolExecutor(8, thread_name_prefix="ms_flow-request")


def hosted(lazy: bool = False, settings: bool = False):
    """A method that the engine's process runs when the engine has a process of its own (see
    `Workspace(engine_host=...)`). `lazy`: one that never builds the engine, run here while there
    is none. `settings`: one that changes the settings, read again here after it."""
    def wrap(method):
        @functools.wraps(method)
        def run(self, *args, **kwargs):
            if self._host != "process" or (lazy and self._engine is None):
                return method(self, *args, **kwargs)
            try:
                return self.engine.call(method.__name__, args, kwargs)
            finally:
                if settings:
                    self.settings_manager.reload()
        return run
    return wrap


class WorkspaceJobApiMixin:
    #: Set by the app: `host_env(address, busy, on_line) -> path` makes sure the host has the
    #: environment that runs its jobs and says where. It is for a host with no `env` named,
    #: before any job runs there. `busy`, when given, returns why that environment is not to
    #: be changed now (see `ms_env.ensure`); `on_line`, when given, is told each line of what
    #: is done there.
    host_env = None
    #: Set by the app: `jobs_setup(workspace)` is called where the jobs run (in the engine's
    #: process when it has one) once the active project's jobs can be submitted there. What the
    #: app's sources and writers read of the project and not of their params is said there.
    #: A module-level function: it travels by name.
    jobs_setup = None
    #: Set by the app: `reads_setup(project_db)` is called in the process of the reads (see
    #: `Workspace.read`) once it has the project, to say what the app's own reads need said of
    #: the store. A module-level function: it travels by name.
    reads_setup = None

    @property
    def engine(self):
        """The engine behind `submit`, built at first use: the one that shares out this machine,
        with its threads as `thread` and its pool of processes as `local`.

        Raises `ms_flow.engine.Busy` when another process of this user already runs one.
        With an engine in a process of its own, this is its `EngineProxy`: the process starts
        aside when a project opens (or here, if that has not happened yet), and a use of it
        after that process died starts another.
        """
        if self._engine is None and self._host == "process":
            with self._hosting:
                if self._engine is None:
                    self._engine = self._start_host()
        if self._engine is None:
            from ms_flow.engine import Engine, ThreadExecutor

            cpus, gpus, mem_mb = _here(self.settings_manager.settings.hosts["local"])
            engine = Engine(cpus=cpus, gpus=gpus, mem_mb=mem_mb, state_dir=self._master_db_path.parent)
            engine.register("thread", ThreadExecutor(cpus * 2))
            self._engine = engine
            self._local_back()
        return self._engine

    _restart_after = 5.0  # s an engine's process lived for another to start when it dies

    def _start_host(self):
        from ms_flow._api_impl.engine_host import callback, start

        # `host_env` is the app's: it is called back here
        proxy = start({"workspace": self._init, "host_env": self.host_env and callback(self.host_env),
                       "jobs_setup": self.jobs_setup},
                      lambda: self._engine_gone(proxy))
        proxy.started = time.monotonic()
        project = self._runtime_state.active_project
        if project is not None and project.context is not None:
            proxy.call("_hosted_open", (str(project.context.id),))
            self._flow = True  # the engine's process has the project: see `_close_project_runtime`
        return proxy

    def _hosted_open(self, project_id: str) -> None:
        """In the engine's process: the project, and its journal, whose opening marks what a
        process before this one left unfinished as interrupted, so the app sees it at once."""
        self.open_project(project_id, touch_master=False)
        self._project_flow()

    @property
    def engine_host(self) -> str:
        """Where the engine runs: `process` or `inline` (see `Workspace`)."""
        return self._host

    def request(self, fn, /, *args, **kwargs) -> Future:
        """Run `fn(workspace, *args, **kwargs)` where the engine runs, and return its `Future`.

        For what the app reads of the active project: with the engine in a process of its own
        the reading happens there, off this process's GIL, and only the value comes back. That
        value should be small (a count, a page). What is big stays there, in what `fn`'s module
        keeps. `fn` travels by name, as a job does: it has to be importable. Its arguments and
        value travel by pickle. Inline, `fn` runs on a thread of this process.
        """
        return _requests().submit(self._request, fn, args, kwargs)

    @hosted()
    def _request(self, fn, args, kwargs):
        return fn(self, *args, **kwargs)

    @property
    def read_host(self) -> str:
        """Where `read` runs: `process` or `engine` (see `Workspace`)."""
        return self._read_host

    def read(self, fn, /, *args, **kwargs) -> Future:
        """`request` for what only reads the project's store, as a table's pages and counts do.

        With `read_host="process"` it runs in a process that does nothing else, so a job that keeps
        the engine busy does not slow it down, nor it the job. There `fn` is given a namespace with
        `project_db` and no more of the workspace. If that process dies the read runs where the
        engine does, and the next one starts another.
        """
        return _requests().submit(self._read, fn, args, kwargs)

    def _read(self, fn, args, kwargs):
        from ms_flow._api_impl.engine_host import EngineGone

        if (reader := self._start_reader()) is not None:
            try:
                return reader._timed(("read", getattr(fn, "__name__", "fn")), (fn, *args), kwargs)
            except EngineGone:
                if reader.closed:  # the project closed meanwhile
                    raise
        return self._request(fn, args, kwargs)

    def _start_reader(self):
        """The process of the reads of the active project, started at its first use; None when the
        reads go with the engine."""
        if self._read_host != "process":
            return None
        with self._reading:
            context = self.active_context
            if self._reader is None and context is not None:
                from ms_flow._api_impl.engine_host import start_reader

                proxy = start_reader({"project": str(context.path), "setup": self.reads_setup},
                                     lambda: self._reader_gone(proxy))
                proxy.started, self._reader = time.monotonic(), proxy
            return self._reader

    def _reader_gone(self, proxy) -> None:
        if proxy.closed:
            return
        proxy.process.join(5)
        with self._reading:  # the start that made it ends first
            if self._reader is proxy:
                self._reader = None
            if time.monotonic() - proxy.started < self._restart_after:
                self._read_host = "engine"  # one that dies young would only die again
        self.app_logger.error("The process of the reads ended: %s.", "another starts at the next one"
                              if self._read_host == "process" else "they run with the engine from now on")

    def _close_reader(self) -> None:
        with self._reading:
            reader, self._reader = self._reader, None
        if reader is not None:
            reader.close()

    def _engine_gone(self, proxy) -> None:
        if not proxy.closed:
            # EOF can arrive before the exiting process releases the engine's file lock.
            proxy.process.join(5)
            if proxy.process.is_alive():
                proxy.process.kill()
                proxy.process.join()
        if self._engine is proxy:
            self._engine = self._flow = None  # the next use starts another
        if proxy.closed:
            return
        self.app_logger.error("The engine's process ended: its jobs are interrupted (see `resume`).")
        # Another starts now, aside: it marks those jobs interrupted. Not for one that died
        # young, which would only die again.
        if self._runtime_state.active_project is not None and time.monotonic() - proxy.started > self._restart_after:
            self._warming = threading.Thread(target=self._warm, name="ms_flow-engine-start", daemon=True)
            self._warming.start()

    def _local_back(self) -> None:
        self._engine.register("local", build_executor("local", self.settings_manager.settings))

    @hosted(lazy=True)
    def _active(self) -> set[str]:
        """The executors that take jobs now. Never builds the engine: before its first use
        nothing does but the pool of this machine."""
        if self._engine is not None:
            return {name for name in self._engine._executors if name != "thread"}
        return {"local"}

    def executors(self) -> list[dict]:
        """One row for each executor kept: `name`, `kind`, `hosts`, `default`, and `state`:
        `on`, `starting`, `off`, or `blocked` when it is off and not to be started now, with
        `why`. Safe to poll."""
        settings, active = self.settings_manager.settings, self._active()
        rows = []
        for name, config in settings.executors.items():
            why = "" if name in active or name in self._starting else blocked(name, settings, active)
            state = "starting" if name in self._starting else "on" if name in active else "blocked" if why else "off"
            rows.append({"name": name, "kind": config.kind, "hosts": list(config.hosts), "state": state, "why": why,
                         "default": name == settings.general.default_executor})
        return rows

    def activate(self, name: str, on_line=None) -> None:
        """Start the executor kept as `name`, which takes jobs under that name from then on.

        Refused with `ValueError` while another active one has one of its machines or is a Ray
        too (see `blocked`). A Ray that takes this machine puts the pool of it aside until it
        is deactivated, so the pool must have no job that has not ended. A host that is not
        reached or not prepared raises, and leaves everything as it was. `on_line` hears what
        is done on a host that is being prepared. It waits for its hosts: not from a thread
        that cannot.
        """
        if name not in self.settings_manager.settings.executors:
            raise ValueError(f"no executor is kept as `{name}`")
        self._starting.add(name)
        try:
            self._activate(name, on_line=on_line)
        finally:
            self._starting.discard(name)

    @hosted()
    def _activate(self, name: str, on_line=None) -> None:
        settings, engine = self.settings_manager.settings, self.engine
        with self._activation:
            if name in engine._executors:
                return
            why = blocked(name, settings, self._active())
            if why:
                raise ValueError(f"`{name}` is not started: {why}")
            config = settings.executors[name]
            aside = config.kind == "ray" and "local" in config.hosts and "local" in engine._executors
            if aside:
                try:
                    engine.unregister("local")
                except ValueError:
                    raise ValueError(f"`{name}` takes this machine, and its pool has jobs that have not ended") from None
            try:
                host_env = self.host_env and (lambda address, busy: self.host_env(address, busy, on_line))
                engine.register(name, build_executor(name, settings, host_env))
            except BaseException:
                if aside:
                    self._local_back()
                raise
            if aside:
                self._aside = name

    @hosted(lazy=True)
    def deactivate(self, name: str) -> None:
        """Stop the executor active as `name`. Refused with `ValueError` while a job submitted
        to it has not ended. The pool of this machine comes back if it was aside for this one."""
        if self._engine is None or name not in self._active():
            return
        with self._activation:
            self._engine.unregister(name)
            if self._aside == name:
                self._aside = None
                self._local_back()

    def _change(self, table: str, name: str, change, fields: dict | None = None) -> None:
        """Run `change` on the entry `name` of `hosts` or `executors`, unless an active executor
        is made of it. The pool of this machine is the one made again with what is kept.

        Saving `fields` that differ from what is kept only where a field is not `guarded` goes
        through while it is active: the active ones made of it take them as they run."""
        settings = self.settings_manager.settings
        executors = settings.executors
        users = [key for key in self._active() & set(executors) if self._engine is not None and
                 (key == name if table == "executors" else name in executors[key].hosts)]
        if users and users != ["local"] and fields is not None and name in getattr(settings, table):
            from pydantic import ValidationError

            from ms_flow.core.settings.models import ExecutorConfig, HostConfig, guarded

            model = HostConfig if table == "hosts" else ExecutorConfig
            kept = getattr(settings, table)[name]
            try:
                new = model.model_validate(fields)  # as `save_host` keeps it: what is not given, its default
            except ValidationError:
                change()  # which says what is wrong with it, as a person reads it
                raise
            if not any(guarded(model, key) for key in model.model_fields if getattr(new, key) != getattr(kept, key)):
                change()
                for user in users:
                    _retake(self._engine.executor(user), self.settings_manager.settings, user)
                return
        if users and users != ["local"]:
            raise ValueError(f"`{table}.{name}` is in use by `{users[0]}`, which is active: deactivate it first")
        with self._activation:
            if users:
                self._engine.unregister("local")  # refused while it has jobs, and then nothing is changed
            try:
                change()
            finally:
                if users:
                    self._local_back()

    @hosted(lazy=True, settings=True)
    def save_host(self, name: str, **fields) -> None:
        """`SettingsManager.save_host`, refused while an active executor works on that machine."""
        self._change("hosts", name, lambda: self.settings_manager.save_host(name, **fields), fields)

    @hosted(lazy=True, settings=True)
    def remove_host(self, name: str) -> None:
        self._change("hosts", name, lambda: self.settings_manager.remove_host(name))

    @hosted(lazy=True, settings=True)
    def save_executor(self, name: str, **fields) -> None:
        """`SettingsManager.save_executor`, refused while that executor is active."""
        self._change("executors", name, lambda: self.settings_manager.save_executor(name, **fields), fields)

    @hosted(lazy=True, settings=True)
    def remove_executor(self, name: str) -> None:
        self._change("executors", name, lambda: self.settings_manager.remove_executor(name))

    def _project_flow(self):
        project = self._require_active_project_runtime()
        if self._flow is None:
            from ms_flow.engine import Flow

            self.engine.attach("project", project.context.path / "executor.db")
            self._flow = Flow(self.engine, project.project_db)
            if self.jobs_setup is not None:
                self.jobs_setup(self)
        return self._flow

    @hosted()
    def submit(self, job, params=None, *, executor: str | None = None, **options) -> int:
        """Run a `ms_flow.engine.job` in the active project and return its id, for `engine.status`
        and `engine.wait`.

        Its results go to the project's store, and the job is recorded in the project's
        `executor.db`: closing the project interrupts it, and submitting it again with the same
        `key=` continues it. `executor` is `thread` or the name of an active one (see
        `activate`), by default the one the settings give (`general.default_executor`);
        `options` are those of `ms_flow.engine.Flow.submit`.
        With the engine in a process of its own, `job` goes there by its name, so it is a
        module-level function, and `params` are values: what the job reads of the project, its
        source and its writer read there.
        """
        flow = self._project_flow()
        name = executor or self.settings_manager.settings.general.default_executor
        self._ready(name)
        return flow.submit(job, params, journal="project", executor=name, **options)

    def _ready(self, name: str) -> None:
        if name not in self._engine._executors:
            raise RuntimeError(
                f"the pool of this machine is aside while `{self._aside}` has it" if name == "local" and self._aside
                else f"`{name}` is not active: see `Workspace.activate`")

    @hosted()
    def origin(self, key: str) -> dict:
        """What the job recorded under `key` in the active project was submitted with: `job` (its
        `module:qualname`), `params` and `options`. Raises for one `resume` cannot submit again."""
        return self._project_flow().origin(key, journal="project")

    @hosted()
    def provenance(self, key: str) -> dict:
        """What the job recorded under `key` in the active project ran with and made, to keep next
        to what it made: `job`, `params` and `options` (its `origin`, when it has one), `executor`,
        `status`, `error`, the times, its counts of elements, and `usage`, where `ran_on` says on
        which machine, with which Python and with which version of ms_flow and of its task's
        package it ran, and `queue` (a campaign's) what the queue's accounting says it used."""
        project = self._runtime_state.active_project
        if project is None:
            raise RuntimeError("no project is open")
        from ms_flow.engine.journal import recorded

        row = next((row for row in recorded(project.context.path / "executor.db") if row["job_id"] == key), None)
        if row is None:
            raise KeyError(f"no job {key!r} on record in this project")
        origin = json.loads(row["spec"] or "{}").get("origin") or {}
        when = {name: time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(row[name])) if row[name] else None
                for name in ("started_at", "finished_at")}
        return {"key": key, "name": row["name"], **origin, "executor": _spec_executor(row["spec"]),
                "status": row["status"], "error": row["error"], **when, "total": row["total"], "done": row["done"],
                "failed": row["failed"], "usage": _usage(row)}

    @hosted()
    def resume(self, key: str, **options) -> int:
        """Submit again the job recorded under `key` (`JobSnapshot.key`) in the active project,
        with the params and options it was submitted with: one that was interrupted (the project
        or the application was closed) or canceled continues where it was. `options` say
        otherwise for this run, and bring what the record cannot keep (`on_terminal`)."""
        from ms_flow.engine.flow import named

        origin = self.origin(key)
        return self.submit(named(origin["job"]), origin["params"], key=key, **{**origin["options"], **options})

    @hosted()
    def move(self, key: str, executor: str, **options) -> int:
        """Continue on `executor` the job recorded under `key`: `resume`, for one that may be running.
        A job this session runs is canceled first and waited for, so not from a thread that cannot
        wait: what its tasks in flight had done is done again there."""
        self.origin(key)  # nothing is canceled for a job that cannot be submitted again,
        self._ready(executor)  # or that has nowhere to go
        for job in self._engine.jobs():
            if job.key == key and job.finished_at is None:
                self._engine.cancel(job.id)
                self._engine.wait(job.id)
        return self.resume(key, executor=executor, **options)

    @hosted()
    def remote_jobs(self, executor: str) -> list[dict]:
        """What the executor of that name has on another machine, whichever session or project
        sent it and with or without a project open: see `RemoteExecutor.jobs_there`. Nothing
        when it runs its jobs here. It asks that machine, so not from a thread that cannot wait."""
        slot = self.engine._executors.get(executor)
        return slot.impl.jobs_there() if hasattr(getattr(slot, "impl", None), "jobs_there") else []

    @hosted(lazy=True)
    def node_metrics(self, executor: str) -> dict:
        """For a Ray executor that is active, the URL where each of its machines says what it is
        using, by host name: see `RayExecutor.nodes`. Nothing for any other, and never builds the
        engine. It asks Ray, so not from a thread that cannot wait."""
        slot = None if self._engine is None else self._engine._executors.get(executor)
        nodes = getattr(getattr(slot, "impl", None), "nodes", None)
        return nodes() if nodes is not None else {}

    @hosted(lazy=True)
    def queue_nodes(self, executor: str) -> list[dict]:
        """For a queue that is active, its nodes and what is taken of each: see
        `RemoteExecutor.queue_nodes`. Nothing for any other, and never builds the engine. It
        asks the login node, so not from a thread that cannot wait."""
        slot = None if self._engine is None else self._engine._executors.get(executor)
        nodes = getattr(getattr(slot, "impl", None), "queue_nodes", None)
        return nodes() if nodes is not None else []

    @hosted()
    def bring_there(self, executor: str, files) -> list[int]:
        """The containers `files` (catalog ids of the active project) that a campaign left on the
        queue `executor`, brought here as far as they are made (see `locations.bring`); the ids
        brought. It asks that machine, so not from a thread that cannot wait."""
        from ms_flow import locations

        project = self._require_active_project_runtime()
        return locations.bring(project.project_db, self.engine.executor(executor), list(files), location=executor)

    @hosted()
    def clean_host(self, executor: str, files=None, confirm: bool = False, dry: bool = False) -> list[dict]:
        """The copies on the queue `executor` of the active project's containers (or of `files`)
        removed where a verified copy is here; the others only with `confirm`; with `dry`, only
        said (see `locations.cleanup`). What each was, `{path, verified, removed}`."""
        from ms_flow import locations

        project = self._require_active_project_runtime()
        return locations.cleanup(project.project_db, self.engine.executor(executor), location=executor,
                                 files=files, confirm=confirm, dry=dry)

    @hosted()
    def remove_remote_job(self, executor: str, dir: str) -> None:
        """Take one of `remote_jobs` out of the queue, with what it has there. One that a job of
        this session waits for is refused: cancel the job."""
        self.engine.executor(executor).remove_there(dir)

    def jobs(self, limit: int | None = None) -> list:
        """The jobs of the active project, oldest first; with `limit`, the last ones.

        What a monitor shows: every job on record in the project's journal, the ones of earlier
        sessions too, each as the engine has it now when it ran it in this session. Reads the
        journal without owning it and never builds the engine, so it is safe to poll.
        """
        project = self._runtime_state.active_project
        if project is None:
            return []
        from ms_flow.engine import JobSnapshot
        from ms_flow.engine.journal import recorded

        live = {(job.key, job.started_at): job for job in self._live_jobs()}
        # A job of an engine's process that died reads as running until the one that replaces it
        # opens the journal, which marks it interrupted (see `_engine_gone`).
        listed = [live.pop((row["job_id"], row["started_at"]), None)
                  or JobSnapshot(None, row["name"], row["status"], row["total"], row["done"], row["failed"], 0,
                                 row["error"], (usage := _usage(row)).get("peak_mem_mb", 0), row["started_at"],
                                 row["finished_at"], row["job_id"], 0,
                                 min(1.0, (row["done"] + row["failed"]) / row["total"]) if row["total"] else None,
                                 executor=_spec_executor(row["spec"]), usage=usage or None)
                  for row in recorded(project.context.path / "executor.db", limit)]
        # One just submitted is not in the file until the journal's next write. Only the active
        # project has jobs that have not ended: closing a project interrupts its own.
        return listed + [job for job in live.values() if job.finished_at is None]

    def _live_jobs(self) -> list:
        engine = self._engine
        if engine is None or self._flow is None:
            return []
        from ms_flow._api_impl.engine_host import EngineGone

        try:
            return engine.jobs()
        except EngineGone:  # its process has just died: its jobs are on record
            return []

    def job_tasks(self, job_id: int | None) -> list:
        """The tasks in flight of a job this session runs, by its `JobSnapshot.id`: see
        `Engine.tasks`. Nothing for a job of another session. Never builds the engine."""
        from ms_flow._api_impl.engine_host import EngineGone

        try:
            return self._engine.tasks(job_id) if self._engine is not None and job_id is not None else []
        except EngineGone:  # its process has just died: nothing is in flight
            return []

    def job_chunks(self, job_id: int | None) -> bytes | None:
        """A byte per chunk of a job this session runs: see `Engine.chunk_states`. None for a job
        of another session or one that ended. Never builds the engine."""
        from ms_flow._api_impl.engine_host import EngineGone

        try:
            return self._engine.chunk_states(job_id) if self._engine is not None and job_id is not None else None
        except EngineGone:  # its process has just died: the job ended here
            return None

    def job_failures(self, key: str, limit: int = 200) -> list[dict]:
        """`attempt`, `error` (the traceback) and `input` (a short repr of the element) of the
        chunks that failed in the job recorded under `key` (`JobSnapshot.key`) in the active
        project, at most `limit`."""
        from ms_flow.engine.journal import failures

        return failures(self._require_active_project_runtime().context.path / "executor.db", key, limit)

    def get_project_store(self):
        return self.advanced.project_store


__all__ = ["WorkspaceJobApiMixin"]
