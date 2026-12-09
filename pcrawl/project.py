from __future__ import annotations

import configparser
import os
import sys
from pathlib import Path

CONFIG_FILE = "pcrawl.cfg"
ENV_SETTINGS_MODULE = "PCRAWL_SETTINGS_MODULE"


def find_config_file(
    start: str | os.PathLike[str] = ".",
    filename: str = CONFIG_FILE,
) -> Path | None:
    """Walk from *start* up to the filesystem root looking for *filename*."""

    current = Path(start).resolve()
    if current.is_file():
        current = current.parent
    while True:
        candidate = current / filename
        if candidate.is_file():
            return candidate
        parent = current.parent
        if parent == current:
            return None
        current = parent


def project_root(start: str | os.PathLike[str] = ".") -> Path | None:
    config = find_config_file(start)
    return config.parent if config is not None else None


def settings_module_from_config(path: str | os.PathLike[str]) -> str | None:
    parser = configparser.ConfigParser()
    parser.read(Path(path), encoding="utf-8")
    return parser.get("settings", "default", fallback=None)


def resolve_settings_module(
    explicit: str | None = None,
    *,
    start: str | os.PathLike[str] = ".",
) -> str | None:
    module = explicit or os.environ.get(ENV_SETTINGS_MODULE) or None
    if module is not None:
        return module
    config = find_config_file(start)
    if config is None:
        return None
    return settings_module_from_config(config)


def inside_project(
    settings_module: str | None = None,
    *,
    start: str | os.PathLike[str] = ".",
) -> bool:
    return resolve_settings_module(settings_module, start=start) is not None


def init_env(
    settings_module: str | None = None,
    *,
    start: str | os.PathLike[str] = ".",
) -> Path | None:
    """Make a pcrawl project importable from the current working directory."""

    root = project_root(start)
    if root is not None:
        normalized = os.path.normcase(os.path.abspath(root))
        known = {
            os.path.normcase(os.path.abspath(path))
            for path in sys.path
            if path
        }
        if normalized not in known:
            sys.path.append(str(root))
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    return root
