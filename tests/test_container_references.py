"""References to another project's containers: they outlive its changes, and are gone when not kept."""
import pyarrow as pa
import pytest

from ms_flow.core.database import ProjectStore
from ms_flow.strata import ContainerReferences, IdSet, Table, read_places


@pytest.fixture
def projects(tmp_path):
    stores = [ProjectStore.open_at(tmp_path / name / "project.db", storage_mode="strata") for name in ("origin", "target")]
    table = Table.grouped(stores[0], "items", {"blob": [pa.field("blob", pa.large_binary())]})
    table.write("blob", {"id": [1, 2, 3], "blob": [b"a", b"b", b"c"]})
    yield *stores, table
    for store in stores:
        store.dispose()


def refer(origin, target, table, ids):
    with ContainerReferences(origin, target) as retained:
        refs = {i: retained.keep(place) for i, place in table.places("blob", IdSet.from_ids(ids)).items()}
        with target.publish():
            retained.register()
    return retained, refs


def test_what_is_kept_is_read_after_the_origin_changes(projects):
    origin, target, table = projects
    _, refs = refer(origin, target, table, [1, 3])
    table.delete([1])
    table.write("blob", {"id": [3], "blob": [b"new"]})
    table.repack()
    assert read_places(ContainerReferences.resolve(target, refs), "blob") == {1: b"a", 3: b"c"}


def test_nothing_is_left_at_the_origin_when_the_import_fails(projects):
    origin, target, table = projects
    place = table.places("blob", IdSet.from_ids([1]))[1]
    with pytest.raises(RuntimeError), ContainerReferences(origin, target) as retained:  # before it is registered
        retained.keep(place)
        assert retained.folder.is_dir()
        raise RuntimeError
    assert not retained.folder.exists()
    with pytest.raises(RuntimeError), ContainerReferences(origin, target) as retained, target.publish():
        ref = retained.keep(place)  # registered in a publication that rolls back
        retained.register()
        raise RuntimeError
    assert not retained.folder.exists()
    with pytest.raises(FileNotFoundError, match="Unknown Strata reference"):
        ContainerReferences.resolve(target, {1: ref})
    with pytest.raises(ValueError, match="different source project"):
        ContainerReferences(origin, origin)


def test_a_moved_origin_is_said_and_can_be_pointed_to_again(projects, tmp_path):
    origin, target, table = projects
    retained, refs = refer(origin, target, table, [2])
    origin.dispose()
    (tmp_path / "origin").rename(tmp_path / "moved")
    with pytest.raises(FileNotFoundError, match="unavailable"):
        ContainerReferences.resolve(target, refs)
    moved = ProjectStore.open_at(tmp_path / "moved" / "project.db", storage_mode="strata")
    try:
        with pytest.raises(FileNotFoundError, match="was not found"):
            ContainerReferences.relocate(target, "0" * 32, moved)
        ContainerReferences.relocate(target, retained.id, moved)
        assert read_places(ContainerReferences.resolve(target, refs), "blob") == {2: b"b"}
    finally:
        moved.dispose()
