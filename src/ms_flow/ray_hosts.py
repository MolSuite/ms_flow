"""A Ray cluster of this machine and others: the head here, each other machine joined over ssh.

The other machines need nothing but an environment that holds the same Ray, the same Python
and the functions that run (see `ms_env.app_recipe`), and to reach this machine and be reached
by it on the ports Ray opens. They join when the executor is made and leave when it is shut down.
"""
from __future__ import annotations

import logging
import platform
import shlex
import socket
import time

from ms_env import Host, HostError

from ms_flow.engine.executors import RayExecutor, _cluster

log = logging.getLogger(__name__)


# What a machine has, asked in its own shell: Linux, or macOS (no /proc, no nproc).
_CPUS = "getconf _NPROCESSORS_ONLN"
_MEMORY_GB = ("awk '/MemTotal/ {print int($2 / 1048576)}' /proc/meminfo 2>/dev/null"
              " || echo $(($(sysctl -n hw.memsize) / 1073741824))")


def _flag(name: str, asked: int, has: str, least: int = 0, times: int = 1) -> str:
    """The option of `ray start` that gives it `ms_flow.core.settings.models.share(asked, has, least)`,
    worked out by the shell of the machine, where `has` is the command that counts what it has."""
    if not asked:
        return ""  # Ray takes all it finds
    want = asked if asked > 0 else f"has + {asked}"
    return (f" --{name}=$(has=$({has}); n=$(({want})); n=$((n > has ? has : n)); "
            f"echo $(((n < {least} ? {least} : n) * {times})))")


def _auth() -> tuple[str, bytes]:
    """What `ray start` on another machine needs to join the Ray of this process: the shell
    words before it, and what goes to its stdin. Ray starts a cluster here with a token that
    every node has to show; it goes through stdin, so no `ps` there lists it."""
    from ray._private.authentication.authentication_utils import is_token_auth_enabled

    if not is_token_auth_enabled():
        return "", b""
    from ray._raylet import AuthenticationTokenLoader

    token = AuthenticationTokenLoader.instance().get_raw_token(ignore_auth_mode=True)
    return 'RAY_AUTH_MODE=token RAY_AUTH_TOKEN="$(cat)" ', token.encode()


class RayOverHosts(RayExecutor):
    """`hosts` as `ssh` names them, `env` the path of the environment on each of them: one for
    all, or one for each. `limits` gives for each the (CPUs, GPUs, GB of memory) that are for
    its tasks, as `HostConfig` counts them: without it a machine gives all it has. `names`, one
    for each, is what `hosts` calls the machine a task runs on (this one is `local`); by default
    its address.

    No machine sees the disk of another: the files of an element travel through Ray.
    """

    def __init__(self, hosts, env, join_seconds: float = 90, limits=None, names=None, **init):
        envs = [env] * len(hosts) if isinstance(env, str) else env
        self._hosts = [(Host(address), shlex.quote(f"{there}/bin/ray")) for address, there in zip(hosts, envs, strict=True)]
        gives = ["".join((_flag("num-cpus", cpus, _CPUS, 1),
                          _flag("num-gpus", gpus, "nvidia-smi --list-gpus 2>/dev/null | wc -l"),
                          _flag("memory", memory_gb, _MEMORY_GB, 1, 2 ** 30)))
                 for cpus, gpus, memory_gb in limits or [(0, 0, 0)] * len(hosts)]
        # ponytail: by hostname, so two machines that share one are shown as the first of them.
        called = {socket.gethostname(): "local"}
        from ray import __version__ as ray_here

        here = (platform.python_version(), ray_here)
        for (host, _ray_there), there, name in zip(self._hosts, envs, names or hosts, strict=True):
            # ponytail: Slurm is the one told apart there (`job_api._login_node` tells SGE too); warned, not refused.
            python = shlex.quote(f"{there}/bin/python")
            said = host.run('command -v sbatch >/dev/null 2>&1 && [ -z "$SLURMD_NODENAME" ] && echo @login; hostname; '
                            f'{python} -c "import sys, ray; print(sys.version.split()[0], ray.__version__)" '
                            '2>/dev/null || echo - -', timeout=60).decode().split()
            # Ray refuses a node whose Python patch differs, only after `join_seconds` and saying nothing.
            found = tuple(said[-2:])
            del said[-2:]
            if found != here:
                has = f"no Python with Ray in {there}" if found[0] == "-" else f"Python {found[0]} and Ray {found[1]}"
                raise HostError(f"{host.address} has {has}; this machine has Python {here[0]} and Ray {here[1]}. "
                                "Ray needs the same on every machine: prepare the host again.")
            if said[0] == "@login":
                said.pop(0)
                log.warning("%s is the login node of a Slurm cluster: the Ray tasks that run there share it with "
                            "every user of the cluster; its queue is the one to run jobs there", host.address)
            called.setdefault(said[0], name)
        # The address of this machine as the others reach it: where their ssh session comes from.
        # ponytail: asked to the first host, so all of them have to be on one network with this machine.
        here = self._hosts[0][0].run("echo ${SSH_CLIENT%% *}", timeout=60).decode().strip()
        super().__init__(None, shared=False, names=called, _node_ip_address=here, **init)
        address = self._ray.get_runtime_context().gcs_address
        auth, token = _auth()
        try:
            for (host, ray_there), given in zip(self._hosts, gives, strict=True):
                # ponytail: `ray stop` ends every Ray of the account on that machine, one left by a
                # session that died included. A host that runs a Ray of its own is not one to list here.
                # `ray start` keeps the limit of open files of the ssh session, often 1024.
                host.run(f"{ray_there} stop >/dev/null 2>&1; ulimit -Sn $(ulimit -Hn); "
                         f"{auth}{ray_there} start --address={address}{given}",
                         data=token, timeout=join_seconds)
            limit = time.monotonic() + join_seconds
            while sum(node["Alive"] for node in self._ray.nodes()) <= len(self._hosts):
                if time.monotonic() > limit:
                    raise HostError(f"the machines that joined the Ray at {address} do not show in it: "
                                    "they have to reach this one, and this one them, on the ports Ray opens")
                time.sleep(0.5)
        except BaseException:
            self.shutdown()
            raise
        self.capacity, self.total = _cluster(self._ray)  # the joined machines count now

    def shutdown(self) -> None:
        for host, ray_there in self._hosts:
            try:
                host.run(f"{ray_there} stop", timeout=60)
            except (HostError, OSError) as error:  # the cluster ends here either way
                log.warning("Ray was not stopped on %s: %s", host.address, error)
        super().shutdown()
