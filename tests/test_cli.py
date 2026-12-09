from __future__ import annotations

import argparse
import sys
from types import ModuleType

import pytest

from pcrawl.cli import build_parser, main


@pytest.fixture(autouse=True)
def _cleanup_imported_modules():
    before = set(sys.modules)
    yield
    for name in set(sys.modules) - before:
        sys.modules.pop(name, None)


def _write(tmp_path, relative: str, source: str) -> None:
    path = tmp_path / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")


def _inject_settings(monkeypatch, name: str, spider_modules: list[str]) -> str:
    module = ModuleType(name)
    module.SPIDER_MODULES = spider_modules
    monkeypatch.setitem(sys.modules, name, module)
    return name


def _write_project(tmp_path, package: str, spiders: str) -> None:
    _write(tmp_path, f"{package}/__init__.py", "")
    _write(tmp_path, f"{package}/spiders.py", spiders)


def test_list_prints_sorted_names(tmp_path, monkeypatch, capsys) -> None:
    _write_project(
        tmp_path,
        "cli_list_project",
        "from pcrawl import Spider\n\n\n"
        "class ZetaSpider(Spider):\n"
        "    name = 'zeta'\n\n\n"
        "class AlphaSpider(Spider):\n"
        "    name = 'alpha'\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    settings = _inject_settings(monkeypatch, "cli_list_settings", ["cli_list_project.spiders"])

    assert main(["list", "--settings-module", settings]) == 0

    assert capsys.readouterr().out.splitlines() == ["alpha", "zeta"]


def test_list_honors_set_overrides(tmp_path, monkeypatch, capsys) -> None:
    _write_project(
        tmp_path,
        "cli_set_project",
        "from pcrawl import Spider\n\n\nclass SoloSpider(Spider):\n    name = 'solo'\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    settings = _inject_settings(monkeypatch, "cli_empty_settings", [])

    assert (
        main(
            [
                "list",
                "-s",
                "SPIDER_MODULES=cli_set_project.spiders",
                "--settings-module",
                settings,
            ]
        )
        == 0
    )

    assert capsys.readouterr().out.splitlines() == ["solo"]


def test_crawl_rejects_import_paths(monkeypatch, capsys) -> None:
    settings = _inject_settings(monkeypatch, "cli_strict_settings", [])

    assert (
        main(["crawl", "tests.helpers:CallbackSpider", "--settings-module", settings])
        == 1
    )
    assert "Spider not found: tests.helpers:CallbackSpider" in capsys.readouterr().err


def test_crawl_argument_is_a_spider_name() -> None:
    parser = build_parser()
    subparsers = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    crawl_help = subparsers.choices["crawl"].format_help()

    assert "import path" not in crawl_help
    assert "SPIDER_MODULES" in crawl_help


def test_crawl_by_name(tmp_path, monkeypatch, capsys) -> None:
    _write_project(
        tmp_path,
        "cli_run_project",
        "from pcrawl import Spider\n\n\nclass NoopSpider(Spider):\n    name = 'noop'\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    settings = _inject_settings(monkeypatch, "cli_run_settings", ["cli_run_project.spiders"])

    assert main(["crawl", "noop", "--settings-module", settings]) == 0

    assert "pcrawl finished:" in capsys.readouterr().out


def test_console_script_cwd_reaches_settings_and_spiders(
    tmp_path, monkeypatch, capsys
) -> None:
    project = tmp_path / "console_project"
    _write(project, "console_spiders/__init__.py", "")
    _write(
        project,
        "console_spiders/basic.py",
        "from pcrawl import Spider\n\n\nclass BasicSpider(Spider):\n"
        "    name = 'console-basic'\n",
    )
    _write(project, "console_settings.py", 'SPIDER_MODULES = ["console_spiders"]\n')
    monkeypatch.chdir(project)
    monkeypatch.setattr(
        sys, "path", [path for path in sys.path if path not in ("", str(project))]
    )

    assert main(["list", "--settings-module", "console_settings"]) == 0

    assert capsys.readouterr().out.splitlines() == ["console-basic"]
