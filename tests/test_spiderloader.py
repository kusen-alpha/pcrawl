from __future__ import annotations

import sys

import pytest

from pcrawl.settings import Settings
from pcrawl.spiderloader import SpiderLoader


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


def test_spider_modules_settings_alias() -> None:
    assert Settings().getlist("SPIDER_MODULES") == []
    assert Settings(SPIDER_MODULES=["pkg.spiders"]).getlist("SPIDER_MODULES") == [
        "pkg.spiders"
    ]
    assert Settings(SPIDER_MODULES="pkg.a, pkg.b").getlist("SPIDER_MODULES") == [
        "pkg.a",
        "pkg.b",
    ]


def test_loads_spiders_recursively(tmp_path, monkeypatch) -> None:
    _write(tmp_path, "loader_pkg/__init__.py", "")
    _write(tmp_path, "loader_pkg/spiders/__init__.py", "")
    _write(
        tmp_path,
        "loader_pkg/spiders/basic.py",
        "from pcrawl import Spider\n\n\nclass BasicSpider(Spider):\n    name = 'basic'\n",
    )
    _write(tmp_path, "loader_pkg/spiders/deep/__init__.py", "")
    _write(
        tmp_path,
        "loader_pkg/spiders/deep/item.py",
        "from pcrawl import Spider\n\n\nclass DeepSpider(Spider):\n    name = 'deep'\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    loader = SpiderLoader(Settings(SPIDER_MODULES=["loader_pkg.spiders"]))

    assert sorted(loader.list()) == ["basic", "deep"]
    assert loader.load("deep").__name__ == "DeepSpider"


def test_duplicate_names_warn_and_last_wins(tmp_path, monkeypatch) -> None:
    source = "from pcrawl import Spider\n\n\nclass DupSpider(Spider):\n    name = 'dup'\n"
    _write(tmp_path, "dup_first.py", source)
    _write(tmp_path, "dup_second.py", source)
    monkeypatch.syspath_prepend(str(tmp_path))

    with pytest.warns(
        UserWarning, match="There are several spiders with the same name"
    ) as caught:
        loader = SpiderLoader(Settings(SPIDER_MODULES=["dup_first", "dup_second"]))

    message = str(caught[0].message)
    assert "(in dup_first)" in message
    assert "(in dup_second)" in message
    assert "This can cause unexpected behavior." in message
    assert loader.load("dup").__module__ == "dup_second"


def test_unknown_spider_raises_key_error() -> None:
    loader = SpiderLoader(Settings())

    with pytest.raises(KeyError, match="Spider not found: nope"):
        loader.load("nope")


def test_discovery_skips_unregisterable_classes(tmp_path, monkeypatch) -> None:
    _write(
        tmp_path,
        "filter_mod.py",
        "from pcrawl import Spider\n\n\n"
        "class NamedSpider(Spider):\n"
        "    name = 'named'\n\n\n"
        "class InstanceNamedSpider(Spider):\n"
        "    def __init__(self):\n"
        "        self.name = 'instance-only'\n\n\n"
        "class NotASpider:\n"
        "    name = 'not-a-spider'\n",
    )
    _write(tmp_path, "reexport_mod.py", "from filter_mod import NamedSpider\n")
    monkeypatch.syspath_prepend(str(tmp_path))

    loader = SpiderLoader(Settings(SPIDER_MODULES=["filter_mod", "reexport_mod"]))

    assert loader.list() == ["named"]


def test_import_error_propagates(tmp_path, monkeypatch) -> None:
    _write(tmp_path, "broken_mod.py", "import definitely_missing_pcrawl_module\n")
    monkeypatch.syspath_prepend(str(tmp_path))

    with pytest.raises(ImportError):
        SpiderLoader(Settings(SPIDER_MODULES=["broken_mod"]))
