import pytest

from mboxmgr.core.workspace import Workspace, WorkspaceLockedError


def test_workspace_creates_derived_directories(tmp_path) -> None:
    workspace = Workspace(tmp_path / "workspace")

    workspace.prepare()

    assert workspace.data_dir.is_dir()
    assert workspace.runtimes_dir.is_dir()
    assert workspace.run_dir.is_dir()
    assert workspace.nginx_dir.is_dir()
    assert workspace.database_path == workspace.data_dir / "mboxmgr.db"


def test_workspace_allows_only_one_manager(tmp_path) -> None:
    first = Workspace(tmp_path / "workspace")
    second = Workspace(tmp_path / "workspace")
    first.acquire()
    try:
        with pytest.raises(WorkspaceLockedError, match="already in use"):
            second.acquire()
    finally:
        first.release()

    second.acquire()
    second.release()
