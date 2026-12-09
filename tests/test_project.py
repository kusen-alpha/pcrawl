from __future__ import annotations

import sys
from types import ModuleType

from pcrawl.project import (
    ENV_SETTINGS_MODULE,
    find_config_file,
    init_env,
    inside_project,
    project_root,
    resolve_settings_module,
)


def test_find_config_file_walks_up_from_subdirectory(tmp_path) -> None:
    config = tmp_path / "pcrawl.cfg"
    config.write_text("[settings]\ndefault = project.settings\n", encoding="utf-8")
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)

    assert find_config_file(nested) == config
    assert project_root(nested) == tmp_path


def test_find_config_file_returns_none_without_config(tmp_path) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()

    assert find_config_file(empty) is None
    assert project_root(empty) is None


def test_resolve_settings_module_prefers_explicit_then_env_then_config(
    tmp_path, monkeypatch
) -> None:
    (tmp_path / "pcrawl.cfg").write_text(
        "[settings]\ndefault = from_config\n", encoding="utf-8"
    )

    assert resolve_settings_module("explicit", start=tmp_path) == "explicit"

    monkeypatch.setenv(ENV_SETTINGS_MODULE, "from_env")
    assert resolve_settings_module(None, start=tmp_path) == "from_env"

    monkeypatch.delenv(ENV_SETTINGS_MODULE)
    assert resolve_settings_module(None, start=tmp_path) == "from_config"
    assert inside_project(None, start=tmp_path) is True


def test_init_env_appends_project_root_once(tmp_path, monkeypatch) -> None:
    (tmp_path / "pcrawl.cfg").write_text(
        "[settings]\ndefault = project.settings\n", encoding="utf-8"
    )
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    monkeypatch.setattr(sys, "path", list(sys.path))

    root = init_env()
    init_env()

    assert root == tmp_path
    matches = [
        path
        for path in sys.path
        if path and path.lower() == str(tmp_path).lower()
    ]
    assert len(matches) == 1
    assert str(nested) in sys.path


def test_settings_load_reads_upward_from_subdirectory(tmp_path, monkeypatch) -> None:
    from pcrawl.settings import Settings

    module = ModuleType("upward_project_settings")
    module.WORKERS = 6
    monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.delenv(ENV_SETTINGS_MODULE, raising=False)
    (tmp_path / "pcrawl.cfg").write_text(
        "[settings]\ndefault = upward_project_settings\n", encoding="utf-8"
    )
    nested = tmp_path / "deep" / "deeper"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)

    assert Settings.load().workers == 6
    assert Settings.load(search_parents=False).workers == 1
