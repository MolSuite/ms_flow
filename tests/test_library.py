"""Libraries: Strata projects registered in projects.db as kind="library", read-only unless edited."""
import pytest

from ms_flow.core.database import MasterDB
from ms_flow.core.project.repository import ProjectRepository
from ms_flow.engine import Busy
from ms_flow.library import (create_library, edit_library, library_home, library_info, list_libraries,
                             open_library)


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.setenv("MOLSUITE_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("MOLSUITE_LIBRARY_HOME", raising=False)
    return MasterDB(tmp_path / "projects.db")


def test_create_registers_a_library_with_its_app_and_type(catalog, tmp_path):
    row = create_library("kinase set", app_id="appA", type_id="appA.structures", catalog=catalog,
                         description="d", layouts={"appA": "4"})
    assert (row.kind, row.app_id, row.type_id) == ("library", "appA", "appA.structures")
    assert row.path == str(library_home() / "kinase set")
    store = open_library(row.path)
    try:
        assert store.project_metadata("appA.layout") == "4"  # the app reads it as one of its projects
        assert store.project_metadata("ms_flow.library.type") == "appA.structures"
        assert store.project_metadata("storage_mode") == "strata"
    finally:
        store.dispose()
    assert library_info(row.path) == {"type_id": "appA.structures", "revision": 0,
                                      "n_bytes": library_info(row.path)["n_bytes"]}


def test_libraries_list_by_affinity_and_stay_out_of_project_lists(catalog, tmp_path):
    create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    create_library("b", app_id="appB", type_id="appB.y", catalog=catalog)
    create_library("c", app_id="appA", type_id="appA.z", catalog=catalog)
    assert sorted(r.name for r in list_libraries(catalog=catalog)) == ["a", "b", "c"]
    assert sorted(r.name for r in list_libraries(app_id="appA", catalog=catalog)) == ["a", "c"]
    assert [r.name for r in list_libraries(type_id="appB.y", catalog=catalog)] == ["b"]
    assert ProjectRepository(catalog).get_total_projects() == 0
    assert ProjectRepository(catalog, kind="library").get_total_projects() == 3


def test_open_is_read_only_and_refuses_what_is_not_a_library(catalog, tmp_path):
    row = create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    store = open_library(row.path)
    try:
        with pytest.raises(Exception, match="readonly"):
            with store.engine.begin() as conn:
                conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES ('x', 'y')")
    finally:
        store.dispose()
    from ms_flow.api import ProjectStore
    ProjectStore.open_at(tmp_path / "plain" / "project.db").dispose()
    with pytest.raises(ValueError, match="not a library"):
        open_library(tmp_path / "plain")


def test_edit_mode_has_one_editor_and_counts_revisions(catalog):
    row = create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    with edit_library(row.path, catalog=catalog) as store:
        with pytest.raises(Busy):
            with edit_library(row.path, catalog=catalog):
                pass
        with store.publish(), store.engine.connect() as conn:
            conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES ('x', 'y')")
        reader = open_library(row.path)  # readers keep reading while it is edited
        assert reader.project_metadata("x") == "y"
        reader.dispose()
    assert library_info(row.path)["revision"] == 1
    with edit_library(row.path, catalog=catalog):  # the lock went with the first editor
        pass
    assert library_info(row.path)["revision"] == 2


def test_home_follows_the_environment(catalog, tmp_path, monkeypatch):
    monkeypatch.setenv("MOLSUITE_LIBRARY_HOME", str(tmp_path / "shared"))
    assert library_home() == tmp_path / "shared"


def test_rename_and_delete(catalog):
    from pathlib import Path
    from ms_flow.library import delete_library, rename_library
    row = create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    rename_library(row.id, "b", catalog=catalog)
    assert [r.name for r in list_libraries(catalog=catalog)] == ["b"]
    delete_library(row.id, catalog=catalog)
    assert list_libraries(catalog=catalog) == [] and not Path(row.path).exists()


def test_a_project_hears_once_of_each_change_to_a_library_it_took_data_from(catalog, tmp_path):
    from ms_flow.core.database.project import ProjectStore
    from ms_flow.library import delete_library, library_changes, record_use, rename_library

    row = create_library("hits", app_id="appA", type_id="appA.x", catalog=catalog)
    project = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        assert not record_use(project, tmp_path / "p")  # a project is not a library: nothing noted
        assert record_use(project, row.path)
        assert library_changes(project) == []
        with edit_library(row.path, catalog=catalog):
            pass
        rename_library(row.id, "best hits", catalog=catalog)
        change = {"path": row.path, "name": "best hits", "revision": 0, "now": 1}
        assert library_changes(project, catalog=catalog) == [change]
        assert library_changes(project, acknowledge=True, catalog=catalog) == [change]
        assert library_changes(project, catalog=catalog) == []  # told once per change
        record_use(project, row.path)  # taken again: the change is the one it has
        delete_library(row.id, catalog=catalog)
        assert library_changes(project, acknowledge=True, catalog=catalog) == [
            {**change, "name": "hits", "revision": 1, "now": None}]
        assert library_changes(project, catalog=catalog) == []
    finally:
        project.dispose()


def test_each_edit_leaves_its_note_in_the_library_log(catalog):
    from ms_flow.library import library_log

    row = create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    assert library_log(row.path) == []
    with edit_library(row.path, catalog=catalog, note={"action": "export", "from": "project 1", "n": 3}):
        pass
    with edit_library(row.path, catalog=catalog):  # no note: still a line, so revisions stay accounted
        pass
    with pytest.raises(RuntimeError):
        with edit_library(row.path, catalog=catalog, note={"action": "failed"}):
            raise RuntimeError("boom")  # a failed edit counts no revision and leaves no line
    first, second = library_log(row.path)
    assert {k: first[k] for k in ("revision", "action", "from", "n")} == {"revision": 1, "action": "export",
                                                                          "from": "project 1", "n": 3}
    assert first["at"].endswith("+00:00") and second["revision"] == 2 and "action" not in second


def test_a_card_travels_in_the_library_and_writing_it_counts_no_revision(catalog):
    from ms_flow.library import library_card, set_library_card

    row = create_library("a", app_id="appA", type_id="appA.x", catalog=catalog)
    assert library_card(row.path) == {"description": "", "license": "", "citation": ""}
    set_library_card(row.path, {"license": "CC-BY-4.0", "citation": "Doe 2026"}, catalog=catalog)
    set_library_card(row.path, {"description": "Kinase hits"}, catalog=catalog)  # fields not given stay
    assert library_card(row.path) == {"description": "Kinase hits", "license": "CC-BY-4.0", "citation": "Doe 2026"}
    assert library_info(row.path)["revision"] == 0
    described = create_library("b", app_id="appA", type_id="appA.x", description="From the start", catalog=catalog)
    assert library_card(described.path)["description"] == "From the start"
    with pytest.raises(ValueError, match="unknown"):
        set_library_card(row.path, {"stars": "5"}, catalog=catalog)
