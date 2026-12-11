from __future__ import annotations

import importlib
import inspect
import pkgutil
import warnings
from collections import defaultdict
from collections.abc import Iterator
from types import ModuleType

from .settings import Settings
from .spider import Spider, SpiderClass, SyncSpider


class SpiderLoader:
    """Discover spiders declared in ``SPIDER_MODULES``.

    Modules are imported eagerly and scanned recursively. Only classes defined
    in the scanned module itself and carrying a non-empty class-level ``name``
    are registered, so imported or re-exported spiders are skipped. Duplicate
    names keep the last loaded class and emit a ``UserWarning``.

    The loader reads project settings, not ``Spider.custom_settings``; a class
    whose ``name`` only exists on instances (the ``Spider.__init__`` fallback)
    is not registered.
    """

    def __init__(self, settings: Settings) -> None:
        self.spider_modules: list[str] = settings.getlist("SPIDER_MODULES")
        self._spiders: dict[str, SpiderClass] = {}
        self._found: dict[str, list[tuple[str, str]]] = defaultdict(list)
        self._load_all_spiders()

    def load(self, spider_name: str) -> SpiderClass:
        try:
            return self._spiders[spider_name]
        except KeyError:
            raise KeyError(f"Spider not found: {spider_name}") from None

    def list(self) -> list[str]:
        return list(self._spiders)

    def _load_spiders(self, module: ModuleType) -> None:
        for spider_cls in _iter_spider_classes(module):
            name = spider_cls.name
            self._found[name].append((module.__name__, spider_cls.__name__))
            self._spiders[name] = spider_cls

    def _load_all_spiders(self) -> None:
        for module_name in self.spider_modules:
            for module in _walk_modules(module_name):
                self._load_spiders(module)
        self._check_name_duplicates()

    def _check_name_duplicates(self) -> None:
        duplicates = [
            f"  {cls} named {name!r} (in {mod})"
            for name, found in self._found.items()
            if len(found) > 1
            for mod, cls in found
        ]
        if not duplicates:
            return
        warnings.warn(
            "There are several spiders with the same name:\n\n"
            + "\n\n".join(duplicates)
            + "\n\n  This can cause unexpected behavior.",
            category=UserWarning,
            stacklevel=2,
        )


def _iter_spider_classes(module: ModuleType) -> Iterator[SpiderClass]:
    for obj in vars(module).values():
        if (
            inspect.isclass(obj)
            and issubclass(obj, (Spider, SyncSpider))
            and obj.__module__ == module.__name__
            and getattr(obj, "name", None)
        ):
            yield obj


def _walk_modules(path: str) -> Iterator[ModuleType]:
    module = importlib.import_module(path)
    yield module
    module_path = getattr(module, "__path__", None)
    if module_path is None:
        return
    for _finder, name, is_package in pkgutil.iter_modules(module_path):
        full_name = f"{path}.{name}"
        if is_package:
            yield from _walk_modules(full_name)
        else:
            yield importlib.import_module(full_name)
