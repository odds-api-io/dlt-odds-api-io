import os

import pytest


@pytest.fixture(autouse=True)
def isolated_dlt_dirs(tmp_path, monkeypatch):
    """Keeps pipeline state and duckdb files of every test in its own temp directory"""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)
    yield


def api_key_from_env() -> str:
    return os.environ.get("SOURCES__ODDS_API_IO__API_KEY") or os.environ.get("ODDS_API_IO_API_KEY", "")
