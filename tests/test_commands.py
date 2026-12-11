from __future__ import annotations

import sys
from pathlib import Path

import pytest

from pcrawl.cli import main


@pytest.fixture(autouse=True)
def _isolated_project(monkeypatch, tmp_path):
    monkeypatch.delenv("PCRAWL_SETTINGS_MODULE", raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    before = set(sys.modules)
    yield
    for name in set(sys.modules) - before:
        sys.modules.pop(name, None)


def _startproject(tmp_path: Path, module: str = "demo_proj", out: str = "out") -> Path:
    assert main(["startproject", module, out]) == 0
    return tmp_path / out


def _write_spider(project: Path, module: str, name: str, source: str) -> None:
    path = project / module / "spiders" / f"{name}.py"
    path.write_text(source, encoding="utf-8")


def test_startproject_creates_scrapy_layout(tmp_path, capsys) -> None:
    project = _startproject(tmp_path)

    config = (project / "pcrawl.cfg").read_text(encoding="utf-8")
    assert "default = demo_proj.settings" in config
    settings = (project / "demo_proj" / "settings.py").read_text(encoding="utf-8")
    assert 'SPIDER_MODULES = ["demo_proj.spiders"]' in settings
    assert (project / "demo_proj" / "spiders" / "__init__.py").is_file()
    assert (project / "demo_proj" / "items.py").is_file()
    assert (project / "demo_proj" / "pipelines.py").is_file()
    assert (project / "demo_proj" / "middlewares.py").is_file()
    assert not list(project.rglob("*.tmpl"))
    assert "genspider" in capsys.readouterr().out


def test_startproject_rejects_existing_config(tmp_path, capsys) -> None:
    _startproject(tmp_path)

    assert main(["startproject", "other", "out"]) == 1
    assert "already exists" in capsys.readouterr().err


def test_startproject_rejects_invalid_names(tmp_path, capsys) -> None:
    assert main(["startproject", "bad-name"]) == 1
    assert "not a valid project name" in capsys.readouterr().err


def test_genspider_creates_listed_spider(tmp_path, monkeypatch, capsys) -> None:
    project = _startproject(tmp_path)
    monkeypatch.chdir(project)

    assert main(["genspider", "my_spider", "example.com"]) == 0
    spider_file = project / "demo_proj" / "spiders" / "my_spider.py"
    source = spider_file.read_text(encoding="utf-8")
    assert "class MySpiderSpider(Spider):" in source
    assert 'name = "my_spider"' in source
    assert "https://example.com" in source

    capsys.readouterr()
    assert main(["list"]) == 0
    assert capsys.readouterr().out.splitlines() == ["my_spider"]


def test_genspider_refuses_overwrite_without_force(
    tmp_path, monkeypatch, capsys
) -> None:
    project = _startproject(tmp_path)
    monkeypatch.chdir(project)
    assert main(["genspider", "dup", "example.com"]) == 0

    assert main(["genspider", "dup", "example.com"]) == 1
    assert "already exists" in capsys.readouterr().err

    assert main(["genspider", "dup", "other.com", "--force"]) == 0
    source = (project / "demo_proj" / "spiders" / "dup.py").read_text(
        encoding="utf-8"
    )
    assert "https://other.com" in source


def test_genspider_requires_newspider_module(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pcrawl.cfg").write_text(
        "[settings]\ndefault = empty_settings\n", encoding="utf-8"
    )
    (tmp_path / "empty_settings.py").write_text("", encoding="utf-8")

    assert main(["genspider", "spider", "example.com"]) == 1
    assert "NEWSPIDER_MODULE" in capsys.readouterr().err


def test_crawl_runs_from_project_subdirectory(
    tmp_path, monkeypatch, capsys
) -> None:
    project = _startproject(tmp_path)
    _write_spider(
        project,
        "demo_proj",
        "noop",
        "from pcrawl import Spider\n\n\n"
        "class NoopSpider(Spider):\n"
        "    name = 'noop'\n",
    )
    nested = project / "sub"
    nested.mkdir()
    monkeypatch.chdir(nested)

    assert main(["crawl", "noop", "--nolog"]) == 0

    assert "pcrawl finished:" in capsys.readouterr().out


def test_crawl_passes_spider_args(tmp_path, monkeypatch, capsys) -> None:
    project = _startproject(tmp_path)
    _write_spider(
        project,
        "demo_proj",
        "arged",
        "from pcrawl import Item, Spider, Task\n\n\n"
        "class ArgedSpider(Spider):\n"
        "    name = 'arged'\n"
        "    region = 'cn'\n"
        "    limit = 0\n\n"
        "    async def start_tasks(self):\n"
        "        yield Task(payload={})\n\n"
        "    async def start_requests(self, task, ctx):\n"
        "        ctx.stats.inc(f'arg.{self.region}.{self.limit}')\n"
        "        yield Item(region=self.region)\n",
    )
    monkeypatch.chdir(project)

    assert (
        main(["crawl", "arged", "-a", "region=sh", "-a", "limit=2", "--json", "--nolog"])
        == 0
    )

    assert '"arg.sh.2": 1' in capsys.readouterr().out


def test_crawl_rejects_malformed_spider_arg(tmp_path, monkeypatch, capsys) -> None:
    project = _startproject(tmp_path)
    _write_spider(
        project,
        "demo_proj",
        "noop",
        "from pcrawl import Spider\n\n\n"
        "class NoopSpider(Spider):\n"
        "    name = 'noop'\n",
    )
    monkeypatch.chdir(project)

    assert main(["crawl", "noop", "-a", "region", "--nolog"]) == 1
    assert "-a expects NAME=VALUE" in capsys.readouterr().err


def test_execute_runs_cli_and_exits_with_code(tmp_path, monkeypatch) -> None:
    from pcrawl.cmdline import execute

    project = _startproject(tmp_path)
    _write_spider(
        project,
        "demo_proj",
        "noop",
        "from pcrawl import Spider\n\n\n"
        "class NoopSpider(Spider):\n"
        "    name = 'noop'\n",
    )
    monkeypatch.chdir(project)

    with pytest.raises(SystemExit) as excinfo:
        execute(["pcrawl", "crawl", "noop", "--nolog"])
    assert excinfo.value.code == 0


def test_execute_propagates_failure_code(tmp_path, monkeypatch, capsys) -> None:
    from pcrawl.cmdline import execute

    monkeypatch.chdir(tmp_path)

    with pytest.raises(SystemExit) as excinfo:
        execute(["pcrawl", "list"])
    assert excinfo.value.code == 1
    assert "not inside a pcrawl project" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv",
    [
        ["list"],
        ["settings"],
        ["genspider", "x", "example.com"],
        ["crawl", "x"],
    ],
)
def test_commands_require_a_project(tmp_path, monkeypatch, argv, capsys) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.chdir(empty)

    assert main(argv) == 1

    assert "not inside a pcrawl project" in capsys.readouterr().err


def test_settings_command_reads_typed_values(tmp_path, monkeypatch, capsys) -> None:
    project = _startproject(tmp_path)
    monkeypatch.chdir(project)
    capsys.readouterr()

    assert main(["settings", "--get", "LOG_LEVEL"]) == 0
    assert capsys.readouterr().out.strip() == "INFO"

    assert main(["settings", "--getint", "WORKERS"]) == 0
    assert capsys.readouterr().out.strip() == "1"

    assert main(["settings", "--getbool", "KEEP_ALIVE"]) == 0
    assert capsys.readouterr().out.strip() == "False"

    assert main(["settings", "--getlist", "SPIDER_MODULES"]) == 0
    assert capsys.readouterr().out.strip() == "['demo_proj.spiders']"


def test_settings_command_merges_spider_custom_settings(
    tmp_path, monkeypatch, capsys
) -> None:
    project = _startproject(tmp_path)
    _write_spider(
        project,
        "demo_proj",
        "tuned",
        "from pcrawl import Spider\n\n\n"
        "class TunedSpider(Spider):\n"
        "    name = 'tuned'\n"
        "    custom_settings = {'WORKERS': 9}\n",
    )
    monkeypatch.chdir(project)
    capsys.readouterr()

    assert main(["settings", "--spider", "tuned", "--getint", "WORKERS"]) == 0
    assert capsys.readouterr().out.strip() == "9"


def test_settings_command_rejects_unknown_spider(
    tmp_path, monkeypatch, capsys
) -> None:
    project = _startproject(tmp_path)
    monkeypatch.chdir(project)

    assert main(["settings", "--spider", "missing"]) == 1
    assert "Spider not found: missing" in capsys.readouterr().err
