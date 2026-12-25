"""The engine in a process of its own, which lives and dies with the application's.

`Workspace` with `engine_host="process"` keeps here, in a child process started at the engine's
first use, a `Workspace` of the same app that runs the engine, the project's writers and the
executors. The application's process keeps the projects, the settings and what reads the data;
what it asks of the engine travels through a pipe (`EngineProxy`). The child is no service: no
port, nothing left behind. It ends when the pipe closes, which is when the application closes or
dies (on Linux the kernel also kills it then: `PR_SET_PDEATHSIG`).

A child that dies leaves the application standing: what waits for it raises `EngineGone`, and
the next use of the engine starts another one, whose journal continues the jobs (`resume`).

What travels is references and values, with pickle: a job goes by its name (its function has
to be importable, as `resume` needs it anyway) and its params as they are; what it reads of the
project, the engine's process reads there. A callable the other side calls back goes as a
reference to it: `CALLBACKS` names those of the calls to the engine, and the arguments of a call
back are all of that kind.

`start_reader` is the same kind of child for `Workspace(read_host="process")`: it has the project's
store and no engine, and only answers `Workspace.read`.
"""
from __future__ import annotations

import atexit
import itertools
import logging
import multiprocessing
import multiprocessing.util  # its exit hook first: `_close_live`, registered after it, runs before it
import os
import pickle
import socket
import sys
import threading
import time
import traceback
import weakref
from concurrent.futures import ThreadPoolExecutor

log = logging.getLogger(__name__)

#: Arguments of a call to the engine that stay in the application: the engine calls them back.
CALLBACKS = frozenset({"on_terminal", "on_line"})


class EngineGone(RuntimeError):
    """The engine's process ended while something waited for it."""


#: While a call of the app waits, the engine's process is asked every `PING_EVERY` s whether it
#: still answers (its reading thread does, however busy the engine); one that has said nothing
#: for `HANG_AFTER` s is taken as hung and killed, and the call raises `EngineGone`. A call may
#: take as long as it needs (`wait`, the start of a remote host) while the process answers.
PING_EVERY, HANG_AFTER = 5.0, 60.0


_side = "app"  # "engine" in the child
_kept: dict[int, object] = {}  # what the other side may call back, by token
_tokens = itertools.count()
_peer = None  # this process's end of the pipe


def _kept_or_stub(side: str, token: int):
    return _kept[token] if side == _side else _Stub(side, token)


class _Stub:
    """A callable of the other process: calling it calls that one, and waits for what it returns."""

    def __init__(self, side: str, token: int):
        self.side, self.token = side, token

    def __call__(self, *args, **kwargs):
        args = tuple(callback(arg) if callable(arg) else arg for arg in args)
        kwargs = {name: callback(value) if callable(value) else value for name, value in kwargs.items()}
        return _peer.call(("call", self.token), args, kwargs)

    def __reduce__(self):
        return _kept_or_stub, (self.side, self.token)


def callback(fn):
    """`fn` as the other process takes it: a call there calls it here."""
    if isinstance(fn, _Stub):
        return fn
    # ponytail: kept for the session, one small entry for each callback sent; drop them once
    # called if a session ever sends millions.
    token = next(_tokens)
    _kept[token] = fn
    return _Stub(_side, token)


def _portable(error: BaseException) -> BaseException:
    """`error` as the other side can read it: some pickle and do not unpickle (an `__init__` with
    arguments of its own), and the reading thread there would find out."""
    try:
        pickle.loads(pickle.dumps(error))
        return error
    except Exception:  # noqa: BLE001 - whatever its own `__reduce__` or `__init__` raises
        plain = RuntimeError(f"{type(error).__name__}: {error}")
        plain.__notes__ = [str(note) for note in getattr(error, "__notes__", ())]
        return plain


class _Peer:
    """One end of the pipe: calls the other end and answers its calls, each on a thread of its own."""

    def __init__(self, conn, serve, on_gone):
        self.conn, self.serve, self.on_gone = conn, serve, on_gone
        self._lock = threading.Lock()
        self._waiting: dict[int, list] = {}
        self._ids = itertools.count()
        self.gone = self.closed = False
        self.on_hang = None  # the app's end: what kills the other process when it stops answering
        self._asked = None  # when the oldest ping still unanswered went
        threading.Thread(target=self._read, name=f"msflow-host-{_side}", daemon=True).start()

    def _send(self, message) -> None:
        payload = pickle.dumps(message)
        with self._lock:
            self.conn.send_bytes(payload)

    def call(self, target, args=(), kwargs=None):
        rid, slot = next(self._ids), [threading.Event(), False, None]
        self._waiting[rid] = slot
        try:
            if self.gone:
                raise OSError
            self._send(("ask", rid, target, args, kwargs or {}))
        except (OSError, EOFError, ValueError):
            self._waiting.pop(rid, None)
            raise EngineGone("the engine's process has ended") from None
        while not slot[0].wait(PING_EVERY):
            if self.on_hang is None:
                continue
            if self._asked is None:
                self._asked = time.monotonic()
                try:
                    self._send(("ping",))
                except (OSError, EOFError, ValueError):
                    pass  # `_read` sees the end
            elif time.monotonic() - self._asked > HANG_AFTER:
                from ms_flow.engine.slow import slow

                slow(f"engine process silent, killed, during {target[1]}",
                     time.perf_counter() - (time.monotonic() - self._asked), always=True)
                self.on_hang()  # its end of the pipe closes: `_read` ends every wait with `EngineGone`
                if not slot[0].wait(HANG_AFTER):
                    raise EngineGone("the engine's process stopped answering")
        if slot[1]:
            return slot[2]
        raise slot[2]

    def _read(self) -> None:
        try:
            while True:
                message = pickle.loads(self.conn.recv_bytes())
                self._asked = None  # it answers
                if message[0] == "ask":
                    threading.Thread(target=self._answer, args=message[1:], daemon=True).start()
                elif message[0] == "ping":
                    self._send(("pong",))
                elif message[0] == "got":
                    _, rid, ok, value = message
                    slot = self._waiting.pop(rid)
                    slot[1], slot[2] = ok, value
                    slot[0].set()
        except (EOFError, OSError):
            pass
        except Exception:  # noqa: BLE001 - whoever waits has to hear of it, whatever it was
            if not self.closed:  # closed while it read: the connection has no handle any more
                log.exception("the pipe with the engine's process cannot be read")
        self.gone = True
        for slot in list(self._waiting.values()):
            slot[1], slot[2] = False, EngineGone("the engine's process has ended")
            slot[0].set()
        self._waiting.clear()
        self.on_gone()

    def _answer(self, rid, target, args, kwargs) -> None:
        try:
            value = _kept[target[1]](*args, **kwargs) if target[0] == "call" else self.serve(target, args, kwargs)
            reply = ("got", rid, True, value)
        except BaseException as error:  # noqa: BLE001 - it is raised on the other side
            error.add_note(f"in the {_side}'s process:\n{traceback.format_exc()}")
            reply = ("got", rid, False, _portable(error))
        try:
            self._send(reply)
        except (OSError, EOFError, ValueError):
            pass  # the other side is gone
        except Exception as error:  # noqa: BLE001 - what it returned or raised does not pickle
            self._send(("got", rid, False, RuntimeError(f"{type(error).__name__}: {error}\n{reply[3]!r}")))

    def close(self) -> None:
        """The other side reads the end of the pipe now: a `close` alone waits for this side's
        reading thread, which holds the socket while it waits."""
        self.closed = True
        end = socket.socket(fileno=self.conn.fileno())  # the pipe is a socketpair
        try:
            end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            end.detach()
        self.conn.close()


class EngineProxy:
    """`Engine`'s methods, run by the engine in the child process. `close` ends that process."""

    def __init__(self, process, peer):
        self.process, self.peer = process, peer

    @property
    def closed(self) -> bool:
        return self.peer.closed

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)

        def run(*args, **kwargs):
            kwargs = {key: callback(value) if key in CALLBACKS and callable(value) else value
                      for key, value in kwargs.items()}
            return self._timed(("engine", name), args, kwargs)
        return run

    def call(self, name: str, args=(), kwargs=None):
        """The child's `Workspace.<name>`."""
        kwargs = {key: callback(value) if key in CALLBACKS and callable(value) else value
                  for key, value in (kwargs or {}).items()}
        return self._timed(("workspace", name), args, kwargs)

    def _timed(self, target, args, kwargs):
        from ms_flow.engine.slow import slow

        started = time.perf_counter()
        try:
            return self.peer.call(target, args, kwargs)
        finally:
            if target[1] != "wait":  # it waits by design
                slow(f"{'read' if target[0] == 'read' else 'engine'} call {target[1]}", started)

    def close(self, timeout: float = 60) -> None:
        self.peer.close()  # the child sees the pipe close, closes its project and engine, and exits
        self.process.join(timeout)
        if self.process.is_alive():
            self.process.kill()
            self.process.join()


_STARTER = ThreadPoolExecutor(1, thread_name_prefix="msflow-engine-start")
_live: weakref.WeakSet[EngineProxy] = weakref.WeakSet()


@atexit.register
def _close_live() -> None:
    """An application that ends without `Workspace.shutdown` closes its engines here, as one
    that shuts down would: not as engines that died."""
    proxies = [proxy for proxy in _live if not proxy.closed]
    for proxy in proxies:
        proxy.peer.close()
    for proxy in proxies:
        proxy.process.join(60)
        if proxy.process.is_alive():
            proxy.process.kill()


def start(init: dict, on_gone) -> EngineProxy:
    """Start the child process with the `Workspace` that `init` describes."""
    global _peer
    proxy = _spawn(_child, init, "engine", on_gone)
    _peer = proxy.peer
    return proxy


def start_reader(init: dict, on_gone) -> EngineProxy:
    """Start the process of the reads: `init` has the `project` folder and the app's `setup`."""
    return _spawn(_reader_child, init, "reader", on_gone)


def _spawn(target, init: dict, name: str, on_gone) -> EngineProxy:
    context = multiprocessing.get_context("spawn")
    mine, theirs = context.Pipe()
    process = context.Process(target=target, args=(theirs, pickle.dumps(init)), name=f"msflow-{name}-host")
    # not a daemon: its executors start processes of their own. Started from a thread that lasts
    # as long as the application: `PR_SET_PDEATHSIG` kills the child when the thread that started
    # it ends, not only its process.
    from ms_flow.engine.slow import slow

    started = time.perf_counter()
    _STARTER.submit(process.start).result()
    slow(f"{name} process start", started)
    theirs.close()
    peer = _Peer(mine, None, on_gone)
    peer.on_hang = process.kill
    proxy = EngineProxy(process, peer)
    _live.add(proxy)
    return proxy


def _die_with_parent() -> None:
    if sys.platform.startswith("linux"):
        import ctypes
        import signal

        ctypes.CDLL(None).prctl(1, signal.SIGTERM)  # PR_SET_PDEATHSIG


def _child(conn, init: bytes) -> None:
    global _side, _peer
    _die_with_parent()
    _side = "engine"
    sys.setswitchinterval(0.001)  # what asks the engine is answered while the delivery writes
    init = pickle.loads(init)
    from ms_flow import logger
    from ms_flow.main import Workspace

    logger.PROCESS_TAG = "engine"  # its lines say so; the console stays the application's
    workspace = Workspace(**init["workspace"], engine_host="inline")
    workspace.host_env, workspace.jobs_setup = init["host_env"], init["jobs_setup"]
    ended = threading.Event()

    def serve(target, args, kwargs):
        kind, name = target
        if kind == "engine":
            return getattr(workspace.engine, name)(*args, **kwargs)
        if name in ("_activate", "deactivate") or name.startswith(("save_", "remove_")):
            workspace.settings_manager.reload()  # the application may have changed them
        return getattr(workspace, name)(*args, **kwargs)

    _peer = _Peer(conn, serve, ended.set)
    ended.wait()
    try:
        workspace.shutdown()
    finally:
        os._exit(0)  # threads of executors may still wait: nothing is left for them


def _reader_child(conn, init: bytes) -> None:
    global _side
    _die_with_parent()
    _side = "reader"
    sys.setswitchinterval(0.001)  # a page is answered while a filter scans
    init = pickle.loads(init)
    from types import SimpleNamespace

    from ms_flow.core.data.held import ram
    from ms_flow.core.database import ProjectStore
    from ms_flow.engine.tokens import physical_memory_mb

    ram.share_of_machine(physical_memory_mb())
    project_db = ProjectStore()
    project_db.connect(init["project"])
    if init["setup"] is not None:
        init["setup"](project_db)
    workspace, ended = SimpleNamespace(project_db=project_db), threading.Event()

    def serve(_target, args, kwargs):
        fn, *args = args
        return fn(workspace, *args, **kwargs)

    _Peer(conn, serve, ended.set)
    ended.wait()
    os._exit(0)  # it only reads: nothing to finish
