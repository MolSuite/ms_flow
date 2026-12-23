"""A remote executor: each of its tasks is a job in the queue of another machine.

The engine hands it elements. It stages them in a directory of that machine, has the queue run
`ms_flow.runner` there and asks every `poll_s` seconds, with one command for all of its jobs,
what the queue says and what the runners have left in their files. An element ends for the
engine as soon as its result is fetched, with the job that computes the others still running.

Nothing listens on the other side: every exchange is a command that ends. A job of the engine
that has a key goes on there with this process gone, and is taken up when it is submitted again.
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import queue
import re
import shlex
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import traceback
import uuid
from pathlib import Path

from ms_env import Host, HostError

from ms_flow import locations
from ms_flow.engine.executors import CANCELED, DONE, ERROR
from ms_flow.core.data.companions import companions, whole
from ms_flow.engine.files import Dir, File, swap
from ms_flow.runner import part_number, read_part, stage

log = logging.getLogger(__name__)
_GONE = "MS_FLOW_GONE"  # what `_said` hears when the directory is not there
# What ssh says when it did not get to the other machine, not what a command there said.
_NOT_THERE = re.compile(r"ssh: |Connection (refused|timed out|reset|closed)|kex_exchange|Broken pipe|"
                        r"Could not resolve|No route to host|Network is unreachable|: 255$")


def unreachable(error: BaseException) -> bool:
    """Whether `error` is the other machine not answering, which asking again later may mend."""
    return isinstance(error, subprocess.TimeoutExpired) or (
        isinstance(error, HostError) and bool(_NOT_THERE.search(str(error))))

# One entry for each kind of queue. `submit` runs in the directory of the job and prints its id
# last; `alive` prints the ids, of those in `{ids}` (with commas), that are queued or running;
# `cancel` stops the job `{id}`; `state`, run in the job's directory once it left the queue, prints
# how it ended, `CANCELLED` first when somebody canceled it, nothing when that is not known (Slurm's
# `NODE_FAIL`, `TIMEOUT`, `OUT_OF_MEMORY`... go in what is said of a job that left early); `why`,
# for a job `{id}` in the queue, `<state>|<reason>`: the queue's word for it (`PENDING`, `qw`,
# `Eqw`...) and why it waits, from the queue's own listing; `usage`, where the queue keeps accounts,
# what its accounting says the job `{id}` used, read by `read_usage` (standard Slurm and Grid Engine
# commands, not a site's own `seff`/`arc.job-info`); `nodes`, the nodes of the queue and what is
# taken of each, read by `read_nodes`.
SCHEDULERS = {
    # Its ids are process ids, which the system gives out again: one counts only while it is this.
    "none": {"submit": "setsid nohup sh job.sh > runner.log 2>&1 < /dev/null & echo $!",
             "alive": "ps -ww -o pid=,args= -p {ids} | awk '/job.sh|ms_flow.runner/ {{print $1}}'",
             "cancel": "ps -ww -o args= -p {id} | grep -q -e job.sh -e ms_flow.runner && kill -- -{id}",
             "state": ":"},
    "slurm": {"submit": "sbatch --parsable job.sh", "alive": "squeue -h -o %i -t PD,CF,R,CG,S,RQ,RS -j {ids}",
              "cancel": "scancel {id}", "state": "sacct -n -X -P -o State -j {id} | head -n 1",
              "why": "squeue -h -o '%T|%r' -j {id}",
              "usage": "sacct -n -P -o JobID,Elapsed,TotalCPU,AllocCPUS,MaxRSS,ReqMem,State -j {id} | sed 's/^/A|/'; "
                       "sstat -n -P -a -o JobID,AveCPU,MaxRSS,NTasks -j {id} 2>/dev/null | sed 's/^/S|/'",
              "nodes": "sinfo -N -h -O 'NodeList:0|,StateLong:0|,CPUsState:0|,Memory:0|,AllocMem:0|,Gres:0|,"
                       "GresUsed:0|,CPUsLoad:0|,Partition:0|'"},
    # Run against Son of Grid Engine 8.1.9 (the vHPC lab's lab/sge). A Grid Engine whose qacct has
    # `deleted_by` says who canceled; SoGE's has not, and its record of a running job that qdel stopped
    # (`failed 100`, exit 137) is that of a runner the system killed. So the template asks for
    # `-notify`: a qdel sends SIGUSR2 to the job a while before SIGKILL, and job.sh leaves a `deleted`
    # mark (its h_rt running out sends nothing: `failed 37`). Cancel from the app (its `cancelled`
    # mark) is exact everywhere. qacct has the record some seconds after the job left the listing
    # (`flush_time` in `qconf -sconf`, 15 s by default): `state` waits for it while the job is not listed.
    # ponytail: 30 s at most.
    "sge": {"submit": "qsub -terse -cwd -S /bin/bash job.sh", "alive": "qstat | awk 'NR > 2 {{print $1}}'",
            "cancel": "qdel {id}",
            "state": "if [ -f deleted ]; then echo CANCELLED; exit 0; fi; for i in $(seq 30); do "
                     "qacct -j {id} > /dev/null 2>&1 || qstat | awk 'NR > 2 {{print $1}}' | grep -qx {id} && break; "
                     "sleep 1; done; qacct -j {id} 2>/dev/null | awk '$1 == \"deleted_by\" {{d = 1}} "
                     "$1 == \"failed\" && $2 != 0 {{$1 = \"\"; f = \"failed\" $0}} END {{print d ? \"CANCELLED\" : f}}'",
            "why": "s=$(qstat | awk -v id={id} '$1 == id {{print $5}}'); "
                   "r=$(qstat -j {id} 2>/dev/null | sed -n 's/^error reason *[0-9]*: *//p' | head -n 1); echo \"$s|$r\"",
            "usage": "qstat -j {id} 2>/dev/null | sed -n 's/^usage *[0-9]*: */U|/p'; qacct -j {id} 2>/dev/null | sed 's/^/Q|/'",
            "nodes": "qhost -q"},
}

# Slurm's states of a job that has not ended yet.
_GOING = {"PENDING", "RUNNING", "SUSPENDED", "REQUEUED", "RESIZING", "COMPLETING", "CONFIGURING", "REQUEUE_HOLD"}


def _seconds(text: str) -> float:
    """`1-02:03:04`, `02:03:04`, `03:04.5` (Slurm), `20.3s` or `20` (qacct), `0:01:02:03` (qstat)."""
    days, _, text = text.strip().removesuffix("s").rpartition("-")
    parts = [float(part) for part in text.split(":")]
    return sum(part * weight for part, weight in zip(reversed(parts), (1, 60, 3600, 86400))) + float(days or 0) * 86400


def _mb(text: str) -> float:
    """`214784K`, `800M`, `4Gc` (Slurm, binary units), `211.738MB` (Grid Engine), in MB."""
    number = re.match(r"([\d.]+)\s*([KMGTP]?)", text.strip())
    return float(number[1]) * 1024 ** ("KMGTP".index(number[2]) - 1 if number[2] else -2)


def read_usage(said: str) -> dict:
    """What the queue's `usage` command said a job used: `wall_s`, `cpu_s` (CPU time, all of its
    CPUs added), `cpus` (allocated), `peak_mem_mb` (of its processes, at most), `mem_mb` (asked for,
    where the queue tells) and `final` (the accounting of a job that ended, else what it is at).
    What the queue did not say is None; a line it says otherwise is left out."""
    used = {"wall_s": None, "cpu_s": None, "cpus": None, "peak_mem_mb": None, "mem_mb": None, "final": False}
    live = 0.0

    def peak(text):
        if text.strip() and text.strip() != "N/A":
            used["peak_mem_mb"] = max(used["peak_mem_mb"] or 0.0, _mb(text))

    for line in said.splitlines():
        kind, _, rest = line.partition("|")
        try:
            if kind == "A":  # sacct: the job, then each of its steps (what they used is on them)
                name, elapsed, cpu, cpus, rss, asked, state = rest.split("|")[:7]
                if "." not in name:
                    used.update(wall_s=_seconds(elapsed), cpu_s=_seconds(cpu), cpus=int(cpus),
                                final=(state.split() or [""])[0] not in _GOING)
                    if asked:  # `c`: per CPU (Slurm before 21.08)
                        used["mem_mb"] = _mb(asked) * (int(cpus) if asked.endswith("c") else 1)
                peak(rss)
            elif kind == "S":  # sstat, while it runs: the steps' CPU time so far
                _, cpu, rss, tasks = rest.split("|")[:4]
                live += _seconds(cpu) * int(tasks or 1)
                peak(rss)
            elif kind == "Q":  # qacct, once it ended: one record each (a parallel job's tasks too)
                key, _, value = rest.partition(" ")
                value, used["final"] = value.strip(), True
                if key == "ru_wallclock":
                    used["wall_s"] = max(used["wall_s"] or 0.0, _seconds(value))
                elif key == "cpu":
                    used["cpu_s"] = (used["cpu_s"] or 0.0) + _seconds(value)
                elif key == "slots":
                    used["cpus"] = max(used["cpus"] or 0, int(value))
                elif key == "maxvmem":
                    peak(value)
            elif kind == "U" and not used["final"]:  # qstat, while it runs: `cpu=00:00:05, mem=..., maxvmem=1.2G`
                fields = dict(field.strip().partition("=")[::2] for field in rest.split(","))
                live = max(live, _seconds(fields.get("cpu") or "0"))
                peak(fields.get("maxvmem", ""))
        except (ValueError, TypeError, IndexError):
            continue
    if not used["final"] and live:
        used["cpu_s"] = max(used["cpu_s"] or 0.0, live)
    return used

def _gres(text: str) -> int:
    """The GPUs in Slurm's `gpu:a100:4(S:0-1),shard:8` (or `gpu:2(IDX:0-1)` used): 4, 2."""
    return sum(int(match[1]) for match in re.finditer(r"(?:^|,)gpu(?::[^:,(]+)*?:(\d+)", text))


def _gb(text: str) -> float:
    return 0.0 if text == "-" else _mb(text) / 1024  # `-`: a Grid Engine host that is down


def read_nodes(said: str) -> list[dict]:
    """What the queue's `nodes` command said: one dict for each node, with `name`, `state`,
    `cpus`, `cpus_used` (allocated), `mem_gb`, `mem_used_gb` (allocated on Slurm, in use on Grid
    Engine), `gpus`, `gpus_used`, `load` and `partitions` (Slurm's; the queues on Grid Engine)."""
    nodes: dict[str, dict] = {}
    host = None
    for line in said.splitlines():
        fields = line.split("|")
        try:
            if len(fields) >= 9:  # sinfo: a node once for each partition it is in
                name, state, cpus, mem, alloc, gres, used, load, partition = (f.strip() for f in fields[:9])
                node = nodes.setdefault(name, {
                    "name": name, "state": state, "cpus": int(cpus.split("/")[3]), "cpus_used": int(cpus.split("/")[0]),
                    "mem_gb": float(mem) / 1024, "mem_used_gb": float(alloc) / 1024, "gpus": _gres(gres),
                    "gpus_used": _gres(used), "load": float(load) if load.replace(".", "", 1).isdigit() else None,
                    "partitions": []})
                node["partitions"].append(partition.rstrip("*"))
                continue
            words = line.split()
            if len(words) == 11 and words[0] not in ("HOSTNAME", "global"):  # qhost
                load = words[6]
                host = nodes[words[0]] = {
                    "name": words[0], "state": "down" if load == "-" else "up", "cpus": int(words[2]), "cpus_used": 0,
                    "mem_gb": _gb(words[7]), "mem_used_gb": _gb(words[8]),
                    "gpus": 0, "gpus_used": 0, "load": None if load == "-" else float(load), "partitions": []}
            elif host is not None and len(words) >= 3 and words[2].count("/") == 2:  # its queues: resv/used/total slots
                if not host["partitions"]:
                    host["cpus"] = 0  # what its queues give, not what it has
                host["partitions"].append(words[0])
                host["cpus_used"] += int(words[2].split("/")[1])
                host["cpus"] += int(words[2].split("/")[2])
        except (ValueError, IndexError):
            continue
    return list(nodes.values())


# What the queue runs, in the directory of the job: the runner with a pool of processes.
JOB_SH = "#!/bin/sh\n@setup@\nexec @python@ -m ms_flow.runner . @runner@\n"

# What a cluster's queue runs, on one node: the runner with a pool of processes, on the CPUs (and
# cards) the queue gave it. On several: Ray on every node of the job and the runner on the first.
# The site's `#SBATCH` (`#$`) lines go first in `@setup@`. The Ray of each job takes a free port
# (`MS_FLOW_RAY_PORT` to choose one), and `MS_FLOW_RAY_IP` is the address its nodes reach the first
# one at (by default its first one). What the job ends stops its own Ray, never another job's.
# Its nodes and the runner show it the job's own token, which Ray asks for since 2.61: in the
# environment, so no `ps` lists it.
# `ray start` keeps the limit of open files it is given, often 1024: too few for its sockets.
TEMPLATES = {
    "none": JOB_SH,
    "slurm": "#!/bin/bash\n@setup@\nset -e\njob=$SLURM_JOB_ID cpus=${SLURM_CPUS_ON_NODE:-1} n=${SLURM_JOB_NUM_NODES:-1}\n"
             'if [ "$n" -le 1 ]; then exec @python@ -m ms_flow.runner . --cpus "$cpus" @runner@; fi\n'
             "port=${MS_FLOW_RAY_PORT:-$(@python@ -c 'import socket; s = socket.socket(); s.bind((\"\", 0)); "
             "print(s.getsockname()[1])')}\n"
             "ip=${MS_FLOW_RAY_IP:-$(hostname -I 2>/dev/null | awk '{print $1}')}\n"
             "ip=${ip:-$(hostname -i | awk '{print $1}')}\n"
             # First: a Ray that started halfway is stopped too. `ray stop` would stop every Ray of the node.
             "trap 'p=$(pgrep -d, -f \"/tmp/ray_$job/\"); [ -z \"$p\" ] || "
             "{ pkill -KILL -P \"$p\"; pkill -KILL -f \"/tmp/ray_$job/\"; }' EXIT\n"
             'ulimit -Sn "$(ulimit -Hn)" || :\n'
             'export RAY_AUTH_MODE=token RAY_AUTH_TOKEN="${RAY_AUTH_TOKEN:-$(od -An -tx1 -N32 /dev/urandom | tr -d " \\n")}"\n'
             'ray start --head --node-ip-address="$ip" --port="$port" --num-cpus="$cpus" --temp-dir="/tmp/ray_$job" \\\n'
             "    --include-dashboard=false >/dev/null\n"
             'srun --nodes=$((n - 1)) --ntasks=$((n - 1)) --exclude="$SLURMD_NODENAME" sh -c \\\n'
             '    "ulimit -Sn \\$(ulimit -Hn); ray start --address=$ip:$port --num-cpus=\\${SLURM_CPUS_ON_NODE:-1} --block" >/dev/null 2>&1 &\n'
             '@python@ -m ms_flow.runner . --ray "$ip:$port" --nodes "$n" @runner@\n',
    # ponytail: one node; a parallel environment over several is the site's own template.
    # A qdel sends SIGUSR2 to the whole job first (`-notify`): the runner ends on it, then the mark.
    # SIGUSR1 comes before a suspension: ignored, the runner too (an ignored signal stays so).
    "sge": '#!/bin/bash\n#$ -notify\n@setup@\ntrap \'\' USR1\ntrap \'touch "${SGE_O_WORKDIR:-.}/deleted"\' USR2\n'
           '@python@ -m ms_flow.runner . --cpus "${NSLOTS:-1}" @runner@\n',
}


class _Task:
    """A task of the engine: the elements it waits for, wherever they are computed."""

    __slots__ = ("tag", "fn", "payloads", "keys", "whole", "single", "cost", "key", "group", "left", "outcome",
                 "canceled")

    def __init__(self, tag, fn, payloads, whole, single, cost, key, keys):
        self.tag, self.fn, self.payloads, self.whole, self.single, self.cost = tag, fn, payloads, whole, single, cost
        # An element is known over there by its key, and without one by nothing: it is nobody else's.
        self.key, self.keys = key, [_name(k) for k in keys] if keys else [uuid.uuid4().hex for _ in payloads]
        self.left = set(range(len(payloads)))  # the elements nothing is known of yet
        self.group = self.outcome = None
        self.canceled = False


class _Queued:
    """A job in the queue and its directory. `waits[i]` is who waits for its element `i`: a task
    and the index it has there, None while nobody asked for it, False once it is answered."""

    __slots__ = ("group", "dir", "id", "keys", "waits", "left", "dirs", "parts", "errors", "done", "ending", "over",
                 "kept")

    def __init__(self, group, dir, keys):
        self.group, self.dir, self.keys, self.waits, self.id = group, dir, keys, [None] * len(keys), None
        self.left = set(range(len(keys)))  # the elements nothing is known of yet
        self.dirs = {}  # where its tasks write over there -> the directory here that it stands for
        self.parts = self.errors = self.done = 0  # the last part fetched, the error lines read, what it had done when sent
        self.ending = self.over = self.kept = False


class _Group:
    """What the other machine has of one job of the engine: directories named `<stem>-<n>`."""

    __slots__ = ("stem", "n", "where", "stash", "done")

    def __init__(self, stem):
        self.stem, self.n, self.done = stem, 0, False  # `done`: nobody will ask it for anything else
        self.where = {}  # the key of an element that is there, not answered -> its job and index
        # ponytail: the results that came with nobody waiting, kept until asked for or the job ends.
        # After reopening that is every result the jobs taken up have, the ones written before
        # closing too. Leave them over there and read them when asked if a job's results are heavy.
        self.stash = {}


def _name(key) -> str:
    return key.hex() if isinstance(key, (bytes, bytearray)) else str(key)


class RemoteExecutor:
    """`host` and `workdir` say where (a relative `workdir` is under the home of the account);
    `scheduler` names an entry of `SCHEDULERS`; `template` is the text of the script the queue
    runs, with `@python@`, `@setup@` (the lines that prepare the environment) and `@runner@`
    (arguments for the runner, like `--ray auto`) filled in. `elements_per_job` is how many
    elements go in each job of the queue, all of them by default, and `max_jobs` how many tasks
    of the engine it holds at once, any number by default. `env` is an environment there that
    holds this package (see `ms_env.app_recipe`): its python runs the runner, with its programs
    first on the `PATH`, and `python` is not asked for.

    The function has to be importable on the other side, and an element that fails and is tried
    again goes in a job of its own. Each `File` in an element travels with the job, once however
    many elements name it, and what a result names under a `Dir` comes back before the result is
    given, unless `shared` says that the other side sees the disk of this one (as it does without
    a `host`).

    `asks` is what each job asks of the queue: the fields of `ms_flow.site_script.RESOURCES` and
    `modules`, written as `#SBATCH` lines above `setup` (see `site_script.directives`); a campaign
    and any job with a key may ask otherwise for itself (`ask`, `script_for`).

    `grow` says what a campaign's job asks for more of when the queue says it ended for want
    of it, `{state: {resource: factor}}` (`{"OUT_OF_MEMORY": {"memory_gb": 2}, "TIMEOUT":
    {"time": 1.5}}`), at most `grow_times` times: it is queued again asking for that, however
    far it went. Slurm only. Nothing by default: a job that left early goes once more as it was.

    `keep_after` is how many days a campaign's directory stays there (see `ms_flow.campaign`)
    once all of it came back or it was canceled: 0 removes it then.

    What it has there of a job with a key (see `outlives` in `ms_flow.engine.executors`) stays
    until the engine says the job ended: closing leaves it running, and the job submitted again
    with its key, from this process or another, waits for the elements that are already there
    instead of sending them. A job without a key is stopped and removed when it is canceled or
    the engine closes.
    """

    # ponytail: no `kill` (no time limit: the queue has its own) and no `progress` inside an element.
    uses_tokens, wants_cost, outlives = False, True, True

    def __init__(self, host: str | None = None, *, workdir: str = "ms_flow_jobs", scheduler: str = "none",
                 template: str = JOB_SH, python: str = "python", setup: str = "", runner: str = "",
                 elements_per_job: int | None = None, max_jobs: int | None = None, poll_s: float = 30,
                 part_seconds: float = 30, shared: bool | None = None, env: str = "", keep_after: float = 7,
                 poll_timeout: float = 120, asks: dict | None = None, grow: dict | None = None,
                 grow_times: int = 2, bring: bool = True):
        self.remote, self.workdir, self.queue = Host(host), shlex.quote(workdir), SCHEDULERS[scheduler]
        if env:
            python = shlex.quote(f"{env}/bin/python")
            # after the setup: a queue reads its directives (`#SBATCH ...`) only above the first command
            setup = f'{setup}\nexport PATH={shlex.quote(env + "/bin")}:"$PATH"'
        self._standard_slurm = scheduler == "slurm" and template == TEMPLATES["slurm"]
        self._script = (scheduler, template.replace("@python@", python).replace("@runner@", runner), setup)
        self.asks, self._asked = dict(asks or {}), {}
        self.script = self.script_for()
        self.capacity, self.batch = max_jobs or sys.maxsize, elements_per_job or sys.maxsize
        self.poll_s, self.part_seconds, self.shared = poll_s, part_seconds, host is None if shared is None else shared
        self.project = None  # set by `Flow.submit`: its files go to its folder there (`locations.place`)
        self.keep_after, self.poll_timeout = keep_after, poll_timeout
        self.bring = bring  # what a campaign keeps there comes here every round (`Campaign._keep_up`)
        self.grow, self.grow_times = dict(grow or {}), grow_times
        # While the other machine does not answer: since when and what was said, for whoever shows
        # the jobs; `retries` grows with each `reconnect`.
        self.unreachable, self.retries, self._misses, self._since = None, 0, 0, None
        self._inbox, self._wake, self._closed = queue.SimpleQueue(), threading.Event(), False
        # The watching thread's own: the tasks not answered, the jobs it has there, the groups of
        # the jobs with a key, and what is to be run there at the end of a round.
        self._tasks, self._jobs, self._groups, self._orders = set(), [], {}, []
        self._thread = threading.Thread(target=self._watch, name="msflow-remote", daemon=True)
        self._thread.start()

    def script_for(self, asks: dict | None = None) -> str:
        """The script of a job that asks the queue for `asks` instead of what the executor asks."""
        from ms_flow.site_script import RESOURCES, directives

        wrong = set(asks or ()) - {*RESOURCES, "modules"}
        if wrong:
            raise ValueError(f"not something a job asks of the queue: {', '.join(sorted(wrong))}")
        scheduler, template, setup = self._script
        return template.replace("@setup@", directives(scheduler, setup=setup, **{**self.asks, **(asks or {})}))

    def node_resources(self, *, resources=None, key=None) -> tuple | None:
        if not self._standard_slurm:
            return None  # a site template can launch its own distributed program
        asks = {**self.asks, **self._asked.get(key, {}), **(resources or {})}
        memory = asks.get("memory_gb")
        return ((asks.get("cpus") or None, asks.get("gpus") or None,
                 memory * 1024 if memory else None),)

    # --- What the engine calls: nothing here waits for the other machine ---------------

    def bind(self, on_done) -> None:
        self._on_done = on_done

    def bind_parts(self, on_part) -> None:
        self._on_part = on_part

    def submit(self, fn, payload, tag, cost=(1, 0, 0), key=None, keys=None):
        return self._tell(_Task(tag, fn, [payload], False, True, cost, key, keys))

    def submit_many(self, fn, payloads, tag, whole=False, cost=(1, 0, 0), key=None, keys=None):
        return self._tell(_Task(tag, fn, payloads, whole, False, cost, key, keys))

    def cancel(self, handle: _Task) -> None:
        handle.canceled = True
        self._wake.set()

    def ask(self, key: str, asks: dict) -> None:
        """The jobs of the engine's job `key` (one in a journal: the engine keeps no other key) ask
        the queue for `asks` instead (see `script_for`)."""
        self.script_for(asks)  # what is not a resource is refused now, not when a job is sent
        self._asked[key] = dict(asks)

    def ended(self, key: str, kept: bool) -> None:
        self._asked.pop(key, None)
        self._tell((key, kept))

    def _tell(self, what):
        self._inbox.put(what)
        self._wake.set()
        return what

    def reconnect(self) -> None:
        """Ask the other machine again now, not when the wait after the last miss ends."""
        self.retries += 1
        self._wake.set()

    def _reached(self, error: BaseException | None = None) -> float:
        """After asking the other machine: how long until asking again. Each miss in a row waits
        twice as long, up to five minutes, and from the third `unreachable` says so."""
        if error is None:
            if self.unreachable:
                log.info("%s answers again", self.remote.address or "this machine")
            self.unreachable, self._misses, self._since = None, 0, None
            return self.poll_s
        self._misses += 1
        self._since = self._since or time.strftime("%H:%M")
        if self._misses >= 3:
            self.unreachable = f"{self.remote.address or 'this machine'} has not answered since {self._since}: {error}"
        return min(self.poll_s * 2 ** self._misses, 300.0)

    def shutdown(self) -> None:
        self._closed = True
        self._wake.set()
        self._thread.join(5)  # ponytail: a command that is taking longer is left to end by itself

    # --- For whoever looks after the other machine: these wait for it, so not for the engine ---

    def queue_nodes(self) -> list[dict]:
        """The nodes of its queue now (`read_nodes`), those of the partition it asks for if it
        asks for one. A queue that has no `nodes` command: none. Waits for the other machine."""
        command = self.queue.get("nodes")
        if not command:
            return []
        nodes = read_nodes(self.remote.run(f"{{ {command}; }} 2>/dev/null; :", timeout=self.poll_timeout).decode(errors="replace"))
        partition = self.asks.get("partition")
        return [node for node in nodes if not partition or partition in node["partitions"]]

    def jobs_there(self) -> list[dict]:
        """What the account has in `workdir` over there, whichever process sent it: for each job
        of the queue its `dir`, the `key` of the job of the engine it belongs to (None without
        one), `fn`, `total`, `done`, `failed`, `status` (what its runner last said, `at` that
        time), `sent_at`, whether it is `in_queue`, and whether this executor is waiting for it
        (`followed`)."""
        found = {}
        for name, data in _untar(self.remote.run(
                f"cd {self.workdir} 2>/dev/null || exit 0; f=$(ls */spec.json */record.json */queue.id "
                "*/progress.json */failed 2>/dev/null); [ -z \"$f\" ] || tar cf - $f 2>/dev/null; :")).items():
            folder, _, file = name.partition("/")
            found.setdefault(folder, {})[file] = data
        ids = {folder: _job_id(has["queue.id"]) for folder, has in found.items() if has.get("queue.id", b"").strip()}
        alive = self.queue["alive"].format(ids=",".join(ids.values()))
        in_queue = set(self.remote.run(f"{{ {alive}; }} 2>/dev/null || :").decode().split()) if ids else set()
        followed = {queued.dir for queued in tuple(self._jobs)}
        rows = []
        for folder, has in sorted(found.items()):
            spec, record, told = (json.loads(has.get(file) or b"{}") for file in ("spec.json", "record.json", "progress.json"))
            rows.append({"dir": folder, "key": record.get("key"), "fn": (spec.get("fn") or "")[:200],
                         "total": spec.get("total"), "done": told.get("done", 0), "failed": told.get("failed", 0),
                         "status": "failed" if "failed" in has else told.get("status", "waiting"), "at": told.get("at"),
                         "sent_at": record.get("at"), "in_queue": ids.get(folder) in in_queue,
                         "followed": folder in followed})
        return rows

    def remove_there(self, dir: str) -> None:
        """Take the job in `dir` (as `jobs_there` names it) out of the queue and remove what it
        has there. Not one this executor is waiting for: that is for canceling its job."""
        if not re.fullmatch(r"c?[0-9a-f]+(-\d+)?", dir):  # `c`: a campaign
            raise ValueError(f"not a directory of a job: {dir!r}")
        if dir in {queued.dir for queued in tuple(self._jobs)}:
            raise ValueError(f"{dir} belongs to a job that is running here: cancel the job")
        said = self.remote.run(f"cat {self.workdir}/{dir}/queue.id 2>/dev/null || :")
        stop = self.queue["cancel"].format(id=_job_id(said)) if said.strip() else ":"
        self.remote.run(f"cd {self.workdir} || exit 1; {stop}; rm -rf {dir} 2>/dev/null || {{ sleep 2; rm -rf {dir}; }}")

    # --- The one thread that talks to the other machine --------------------------------

    def _watch(self) -> None:
        due, retries = 0.0, self.retries
        while True:
            live = [queued for queued in self._jobs if not queued.over]
            woken = self._wake.wait(max(0.0, due - time.monotonic()) if live else None)
            self._wake.clear()
            closed = self._closed  # read first: what the engine said before closing is still done
            for task in [task for task in self._tasks if task.canceled]:
                self._cancel(task)
            while not self._inbox.empty():
                what = self._inbox.get()
                try:
                    if not isinstance(what, _Task):
                        self._ended(*what)
                    elif what.canceled or closed:
                        self._on_done(what.tag, CANCELED, None, None, 0)
                    else:
                        self._accept(what)
                except Exception:
                    log.warning("could not reach %s", self.remote.address or "this machine", exc_info=True)
            live = [queued for queued in self._jobs if not queued.over]
            if retries != self.retries:
                due, retries = 0.0, self.retries
            if live and not closed and (time.monotonic() >= due or (woken and any(q.ending for q in live))):
                try:
                    self._poll(live)
                    due = time.monotonic() + self._reached()
                except Exception as error:  # the network, most likely: a later round asks again
                    due = time.monotonic() + self._reached(error)
                    log.warning("could not ask %s about its jobs", self.remote.address or "this machine", exc_info=True)
            if closed:  # what only waited for its job to leave the queue by itself waits no longer
                for group in {queued.group for queued in self._jobs if queued.group.done}:
                    self._stop(group, now=True)
            self._sweep()
            if closed:
                return

    def _accept(self, task: _Task) -> None:
        """Take a task: each element is waited for where it already is, and sent if it is nowhere."""
        try:
            group = task.group = self._group(task.key)
            fresh = []
            for index, key in enumerate(task.keys):
                queued, at = group.where.get(key, (None, None))
                if queued is not None and queued.waits[at] is None:
                    queued.waits[at] = (task, index)
                elif key not in group.stash:
                    fresh.append(index)
            if fresh:
                self._send(task, group, fresh)
        except Exception:
            self._tasks.discard(task)
            for queued in self._jobs:  # whatever it had got to wait for is free again
                queued.waits = [None if waits and waits[0] is task else waits for waits in queued.waits]
            return self._over(task, ERROR, None, "the job could not be sent\n" + traceback.format_exc())
        self._tasks.add(task)
        task.payloads = task.fn = None  # they are over there now
        for index, key in enumerate(task.keys):
            if key in group.stash:
                self._end(task, index, DONE, group.stash.pop(key), None)

    def _group(self, key) -> _Group:
        if key is None:
            return _Group(uuid.uuid4().hex[:12])
        group = self._groups.get(key)
        if group is None:
            group = self._take_up(_Group(hashlib.blake2b(key.encode(), digest_size=8).hexdigest()))
            self._groups[key] = group
        return group

    def _take_up(self, group: _Group) -> _Group:
        """Find the jobs an earlier run left there for this group. One command."""
        files = _untar(self.remote.run(
            f"cd {self.workdir} 2>/dev/null || exit 0; f=$(ls {group.stem}-*/record.json {group.stem}-*/queue.id "
            f"{group.stem}-*/errors.jsonl {group.stem}-*/failed 2>/dev/null); [ -z \"$f\" ] || tar cf - $f 2>/dev/null; :"))
        for name in sorted(files):
            folder, _, file = name.partition("/")
            group.n = max(group.n, int(folder.rpartition("-")[2]) + 1)
            if file != "record.json" or f"{folder}/failed" in files:  # a job given up is only looked at
                continue
            if f"{folder}/queue.id" not in files:  # it never got to the queue
                self._orders.append(f"rm -rf {folder};")
                continue
            record = json.loads(files[name])
            queued = _Queued(group, folder, record["keys"])
            queued.id, queued.dirs = _job_id(files[f"{folder}/queue.id"]), record["dirs"]
            # What failed there is not waited for: asked for again, it is run again.
            failed = files.get(f"{folder}/errors.jsonl", b"").splitlines()
            queued.errors = len(failed)
            for index in {json.loads(line)["index"] for line in failed}:
                queued.waits[index] = False
                queued.left.discard(index)
            for index in queued.left:
                group.where[queued.keys[index]] = (queued, index)
            self._jobs.append(queued)
        return group

    def _send(self, task: _Task, group: _Group, indexes: list) -> None:
        queued = _Queued(group, f"{group.stem}-{group.n}", [task.keys[index] for index in indexes])
        with tempfile.TemporaryDirectory() as tmp:
            cpu, gpu, mem_mb = task.cost
            payloads, carried, placed = [task.payloads[index] for index in indexes], {}, set()
            uid = locations.uid(self.project) if self.project is not None else None

            def carry(mark):
                if isinstance(mark, Dir):
                    there = next((there for there, here in queued.dirs.items() if here == mark), f"out/{len(queued.dirs)}")
                    queued.dirs[there] = str(mark)
                    return Dir(there)
                path = uid and locations.inside(self.project, mark)
                if path:  # the project's files go to its folder there once, for every job (`locations.place`)
                    placed.add(str(mark))
                    return File(f"../projects/{uid}/{path}")
                if mark not in carried:
                    carried[mark] = f"files/{len(carried)}/{os.path.basename(mark)}"
                    for companion in companions(mark):  # beside it there (I14)
                        carried[companion] = f"{carried[mark]}{companion[len(mark):]}"
                return File(carried[mark])

            if not self.shared:
                payloads = [swap(payload, carry) for payload in payloads]
                if placed:
                    locations.place(self.project, self, sorted(placed))
            stage(tmp, task.fn, payloads, batched=task.whole, part_seconds=self.part_seconds,
                  cpu=cpu, gpu=gpu, mem_mb=mem_mb)
            Path(tmp, "job.sh").write_text(self.script_for(self._asked.get(task.key)))
            # What another run needs to take this job up: whose it is, its elements in order, its dirs.
            Path(tmp, "record.json").write_text(json.dumps({"key": task.key, "keys": queued.keys, "dirs": queued.dirs,
                                                            "at": time.time()}))
            where = f"{self.workdir}/{queued.dir}"
            with tempfile.TemporaryFile() as packed:  # on disk: the job and its files, of any size
                with tarfile.open(fileobj=packed, mode="w", dereference=True) as tar:
                    tar.add(tmp, arcname=".")
                    for here, there in carried.items():
                        tar.add(here, arcname=there)
                packed.seek(0)
                group.n += 1
                queued.id = self._queue(f"mkdir -p {where} && cd {where} && tar xf -", packed)
        for at, index in enumerate(indexes):
            queued.waits[at] = (task, index)
            group.where[queued.keys[at]] = (queued, at)
        self._jobs.append(queued)

    def _queue(self, first: str, data=b"") -> str:
        """Queue the job of the directory `first` goes to, unless its job is in the queue already
        (another client of the same campaign queued it): one at a time, under a lock that a client
        killed while holding it holds for 30 s at most. Its id either way."""
        # In `$( )`: a `&` in what submits must not send what comes before it to the background too.
        alive = self.queue["alive"].format(ids="$id")
        return _job_id(self.remote.run(
            f"{first} && {{ for i in $(seq 30); do mkdir .queueing 2>/dev/null && break; sleep 1; done; "
            f"id=$(cat queue.id 2>/dev/null); if [ -n \"$id\" ] && {{ {alive}; }} 2>/dev/null | grep -qx \"$id\"; "
            f"then echo \"$id\"; else id=$({self.queue['submit']}) && echo \"$id\" > queue.id && echo \"$id\"; fi; "
            "s=$?; rmdir .queueing 2>/dev/null; exit $s; }", data))

    def _said(self, dir: str) -> str:
        """Where the job's directory is and the last lines its queue's output and the runner wrote,
        or that it is gone: what an error from over there ends with."""
        where = f"{self.workdir}/{dir} on {self.remote.address or 'this machine'}"
        try:
            said = self.remote.run(
                f"cd {self.workdir}/{dir} 2>/dev/null || {{ echo {_GONE}; exit 0; }}; "
                "for f in $(ls -t slurm-*.out job.sh.[oe][0-9]* runner.log 2>/dev/null | head -n 3); do "
                "echo \"--- $f\"; tail -n 20 \"$f\"; done; :").decode(errors="replace").strip()
        except Exception:  # ponytail: the error it ends goes without them
            return f"\nits directory is kept: {where}"
        if said == _GONE:
            return f"\nits directory {where} is no longer there (removed by a purge of the scratch?)"
        return f"\nits directory is kept: {where}" + (f"; the last it wrote:\n{said}" if said else "")

    def _cancel(self, task: _Task) -> None:
        self._tasks.discard(task)
        for queued in self._jobs:
            if queued.group is task.group:
                queued.waits = [None if waits and waits[0] is task else waits for waits in queued.waits]
        if task.key is None:
            self._stop(task.group)
        self._over(task, CANCELED, None, None)

    def _ended(self, key: str, kept: bool) -> None:
        if kept:  # it goes on there; here it is forgotten until its key comes again
            group = self._groups.pop(key, None)
            self._jobs = [queued for queued in self._jobs if queued.group is not group]
        else:  # whatever there is of it there, from this run or an earlier one
            self._stop(self._group(key))
            del self._groups[key]

    def _stop(self, group: _Group, now: bool = False) -> None:
        """Nobody will ask this group for anything else: its jobs leave the queue and their
        directories go, at once if something was left to compute (or `now`) and when they end
        by themselves if not."""
        group.done = True
        for queued in self._jobs:
            if queued.group is group and not queued.over and (now or queued.left):
                self._orders.append(f"{self.queue['cancel'].format(id=queued.id)};")
                queued.over = True

    def _sweep(self) -> None:
        for queued in self._jobs:
            if queued.over and queued.group.done and not queued.kept:
                # A runner that is being stopped may write once more while its directory is removed.
                self._orders.append(f"rm -rf {queued.dir} 2>/dev/null || {{ sleep 2; rm -rf {queued.dir}; }};")
        self._jobs = [queued for queued in self._jobs if not (queued.over and queued.group.done)]
        if self._orders:
            orders, self._orders = self._orders, []
            try:
                self.remote.run(f"cd {self.workdir} || exit 1; " + " ".join(orders) + " :")
            except Exception:  # ponytail: tried again at the end of the next round, whenever that is
                self._orders = orders + self._orders
                log.warning("could not tidy up on %s", self.remote.address or "this machine", exc_info=True)

    def _poll(self, jobs: list) -> None:
        # One command: who is in the queue, and a tar of every progress file, list of errors and
        # part of results that is new. A part is listed only once it has its name, so it is whole.
        alive = self.queue["alive"].format(ids=",".join(queued.id for queued in jobs))
        asked = " ".join(f"{queued.dir}:{queued.parts}" for queued in jobs)
        # ponytail: a round longer than `poll_timeout` is a miss, also one that was only slow (a
        # backlog of parts after an outage on a slow link); a cap of parts per round if that shows.
        files = _untar(self.remote.run(
            f"cd {self.workdir} || exit 1; t=.poll.$$; {{ {alive}; }} > $t.alive 2>/dev/null; echo $t.alive > $t; "
            f"for a in {asked}; do d=${{a%:*}}; n=${{a#*:}}; "
            "ls $d/results 2>/dev/null | awk -v d=$d -v n=$n -F'[-.]' "
            "'/^part-/ && $2 + 0 > n {print d \"/results/\" $0}'; "
            "for f in $d/progress.json $d/errors.jsonl; do [ -f $f ] && echo $f; done; done >> $t; "
            "tar czf - -T $t 2>/dev/null; rm -f $t $t.alive", timeout=self.poll_timeout))
        in_queue = set(next(data for name, data in files.items() if name.endswith(".alive")).decode().split())
        for queued in jobs:
            self._read(queued, files, queued.id in in_queue)

    def _read(self, queued: _Queued, files: dict, in_queue: bool) -> None:
        told = json.loads(files.get(f"{queued.dir}/progress.json") or b"{}")
        parts = sorted(name for name in files if name.startswith(f"{queued.dir}/results/"))
        if parts and queued.dirs and "home" not in told:
            return  # not yet known where its tasks write: the next round reads these parts
        pairs = [pair for name in parts for pair in read_part(io.BytesIO(files[name]))]
        if pairs and queued.dirs:
            pairs = self._bring(queued, told["home"], pairs)
        for index, result in pairs:
            self._answer(queued, index, DONE, result, None)
        if parts:
            queued.parts = max(queued.parts, part_number(parts[-1]))
        lines = files.get(f"{queued.dir}/errors.jsonl", b"").splitlines()
        for line in lines[queued.errors:]:
            row = json.loads(line)
            self._answer(queued, row["index"], ERROR, None, row["error"])
        queued.errors = len(lines)
        over = told.get("status") in ("completed", "completed_with_errors", "failed")
        if in_queue and not over:
            queued.ending = False
        elif not queued.left:
            queued.over = True
        elif not queued.ending:  # its last part may have got its name while this round was being read
            queued.ending = True
            self._wake.set()
        elif not over and told.get("done", 0) > queued.done:
            # Out of the queue before its end (its time ran out) and further than it was: once more,
            # and the runner goes on from its journal.
            queued.done, queued.ending = told["done"], False
            queued.id = self._queue(f"cd {self.workdir}/{queued.dir}")
        else:
            why = told.get("error") or "the job left the queue before its end, no further than when it was sent"
            why += self._said(queued.dir)
            queued.over = queued.kept = True
            self._orders.append(f"touch {queued.dir}/failed;")  # so that no later run waits for it
            for index in tuple(queued.left):
                self._answer(queued, index, ERROR, None, why)

    def _bring(self, queued: _Queued, home: str, pairs: list) -> list:
        """The results with the paths they have here, once what they name is here."""
        root, wanted = f"{home}/out/", set()

        def here(text):
            if not text.startswith(root):
                return text
            n, _, rest = text[len(root):].partition("/")
            wanted.update(whole(f"{queued.dir}/out/{n}/{rest}"))  # a container comes with its index
            return os.path.join(queued.dirs[f"out/{n}"], rest)

        pairs = [(index, swap(result, here, str)) for index, result in pairs]
        if wanted:
            # What a result names and is not there is the task's to explain, not a reason to stop.
            packed = self.remote.run(f"cd {self.workdir} && tar cf - --ignore-failed-read -T - 2>/dev/null || :",
                                     "\n".join(sorted(wanted)).encode())
            files = _untar(packed)
            # The data first, its index last, each whole or not there: an index never names bytes
            # that have not arrived.
            for name in sorted(files, key=lambda name: whole(name)[0] != name):
                n, _, rest = name[len(queued.dir) + 5:].partition("/")
                if ".." in rest.split("/"):
                    raise HostError(f"a file that would land outside its directory: {name}")
                target = Path(queued.dirs[f"out/{n}"], rest)
                target.parent.mkdir(parents=True, exist_ok=True)
                coming = target.with_name(target.name + ".tmp")
                coming.write_bytes(files[name])
                os.replace(coming, target)
        return pairs

    def _answer(self, queued: _Queued, index: int, status: str, result, error) -> None:
        """An element of a job of the queue ended: for whoever waits for it, or for whoever asks later."""
        if index not in queued.left:  # a part that a killed run wrote twice says it twice
            return
        queued.left.discard(index)
        key, waits, group = queued.keys[index], queued.waits[index], queued.group
        queued.waits[index] = False
        if group.where.get(key) == (queued, index):
            del group.where[key]
        if waits:
            self._end(*waits, status, result, error)
        elif status == DONE and not group.done:
            group.stash[key] = result

    def _end(self, task: _Task, index: int, status: str, result, error) -> None:
        task.left.discard(index)
        if task.single:
            task.outcome = (status, result, error)
        else:
            self._on_part(task.tag, index, status, result, error)
        if not task.left:
            self._tasks.discard(task)
            if task.key is None:
                self._stop(task.group)
            self._over(task, *(task.outcome or (DONE, (), None)))  # of several, each one ended ahead

    def _over(self, task: _Task, status: str, result, error) -> None:
        tag, task.tag = task.tag, None
        if tag is not None:
            self._on_done(tag, status, result, error, 0)


def _job_id(said: bytes) -> str:
    return said.split()[-1].decode().split(";")[0]  # Slurm may print `id;cluster`


def _untar(data: bytes) -> dict:
    if not data:
        return {}
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        return {member.name: tar.extractfile(member).read() for member in tar if member.isfile()}
