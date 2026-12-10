import pytest

from mboxmgr.core.config import get_settings


@pytest.fixture(autouse=True)
def isolated_workspace(monkeypatch, tmp_path):
    monkeypatch.setenv("MBOX_MANAGER_WORKSPACE", str(tmp_path / "workspace"))
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()
