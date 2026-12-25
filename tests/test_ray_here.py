"""A job that reads the disk of this machine (`here=True`) on a Ray whose other nodes do not see
it: its tasks stay on the node of this machine and read the files in place."""
import os

import pytest

from benchmarks.refactor_optimization import workers
from ms_flow.engine import Engine, File

ray = pytest.importorskip("ray")
pytestmark = [pytest.mark.slow, pytest.mark.xdist_group("ray_cluster")]


# First: the cluster of the module is not up yet, and one Ray at a time.
def test_here_is_refused_where_this_machine_runs_nothing(tmp_path):
    from ray.cluster_utils import Cluster

    from ms_flow.engine import RayExecutor

    headless = Cluster(initialize_head=True, head_node_args={"num_cpus": 0})
    headless.add_node(num_cpus=1)
    try:
        with Engine(cpus=1) as engine:
            engine.register("ray", RayExecutor(address=headless.address, shared=False))
            with pytest.raises(ValueError, match="runs no task on this machine"):
                engine.submit("ray", workers.noop, [{}], here=True)
    finally:
        headless.shutdown()


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    from ray.cluster_utils import Cluster

    disk = tmp_path_factory.mktemp("far")
    cluster = Cluster(initialize_head=True, head_node_args={"num_cpus": 1})
    cluster.add_node(num_cpus=4, env_vars={"TMPDIR": str(disk)})
    cluster.far_disk = str(disk)
    yield cluster
    cluster.shutdown()


def test_here_tasks_stay_on_this_machine_and_read_in_place(cluster, tmp_path):
    from ms_flow.engine import RayExecutor

    (tmp_path / "in.arrows").write_bytes(b"x" * 1000)
    (tmp_path / "in.arrows.index").write_bytes(b"")
    inode = os.stat(tmp_path / "in.arrows").st_ino
    got = []
    with Engine(cpus=1) as engine:
        engine.register("ray", RayExecutor(address=cluster.address, shared=False))
        job = engine.submit("ray", workers.landed, [{"container": File(tmp_path / "in.arrows")}] * 6,
                            here=True, on_results=got.extend)
        assert engine.wait(job, 180).status == "completed"
    assert len(got) == 6
    assert all(read["ino"] == inode for _, read in got)  # the file itself, not a copy
    assert not any(read["tmp"].startswith(cluster.far_disk) for _, read in got)
