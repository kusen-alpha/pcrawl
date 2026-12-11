from __future__ import annotations

import functools
import importlib
import json
import logging
import os
from collections.abc import Iterator, Mapping
from copy import copy as shallow_copy
from dataclasses import MISSING, dataclass, field, fields
from pathlib import Path
from types import ModuleType
from typing import Any

from . import default_settings as _defaults
from .exceptions import ConfigError
from .project import (
    CONFIG_FILE,
    ENV_SETTINGS_MODULE,
    find_config_file,
    settings_module_from_config,
)

QueueOrder = _defaults.QueueOrder

DEFAULT_CONFIG_FILE = CONFIG_FILE

# Scrapy-style names are accepted in settings modules and ``-s`` overrides.
# Unknown uppercase names are still stored and readable through ``get()``.
_ALIASES = {
    "NAME": "name",
    "WORKERS": "workers",
    "CONCURRENCY": "workers",
    "CONCURRENT_REQUESTS": "workers",
    "IDLE_TIMEOUT": "idle_timeout",
    "KEEP_ALIVE": "keep_alive",
    "QUEUE_ORDER": "queue_order",
    "CLAIM_POLL_INTERVAL": "claim_poll_interval",
    "INFLIGHT_TIMEOUT": "inflight_timeout",
    "MAX_RETRIES": "request_max_retries",
    "RETRY_TIMES": "request_max_retries",
    "RETRY_DELAY": "request_retry_delay",
    "TASK_MAX_RETRIES": "task_max_retries",
    "TASK_RETRY_DELAY": "task_retry_delay",
    "TASK_SEED_HIGH_WATERMARK": "task_seed_high_watermark",
    "TASK_DEDUP_TTL": "task_dedup_ttl",
    "TASK_DEDUP_CAPACITY": "task_dedup_capacity",
    "REQUEST_HIGH_WATERMARK": "request_high_watermark",
    "REQUEST_MAX_RETRIES": "request_max_retries",
    "REQUEST_RETRY_DELAY": "request_retry_delay",
    "REQUEST_RETRY_HTTP_CODES": "request_retry_http_codes",
    "REQUEST_RETRY_PRIORITY_ADJUST": "request_retry_priority_adjust",
    "REQUEST_RETRY_MAX_DELAY": "request_retry_max_delay",
    "REQUEST_DEDUP_TTL": "request_dedup_ttl",
    "REQUEST_DEDUP_CAPACITY": "request_dedup_capacity",
    "RETRY_HTTP_CODES": "request_retry_http_codes",
    "RETRY_PRIORITY_ADJUST": "request_retry_priority_adjust",
    "RETRY_MAX_DELAY": "request_retry_max_delay",
    "DOWNLOAD_TIMEOUT": "download_timeout",
    "DOWNLOAD_DELAY": "download_delay",
    "RANDOMIZE_DOWNLOAD_DELAY": "randomize_download_delay",
    "CONCURRENT_REQUESTS_PER_DOMAIN": "concurrent_requests_per_domain",
    "AUTOTHROTTLE_ENABLED": "autothrottle_enabled",
    "AUTOTHROTTLE_START_DELAY": "autothrottle_start_delay",
    "AUTOTHROTTLE_MAX_DELAY": "autothrottle_max_delay",
    "CALLBACK_EXCEPTIONS_FATAL": "callback_exceptions_fatal",
    "WORKER_RESTART_LIMIT": "worker_restart_limit",
    "FEED_OUTPUT": "feed_output",
    "FEED_URI": "feed_output",
    "FEED_FORMAT": "feed_format",
    "FEED_APPEND": "feed_append",
    "FEED_ENCODING": "feed_encoding",
    "FEED_TEMP_DIR": "feed_temp_dir",
    "USER_AGENT": "user_agent",
    "TRUST_ENV": "trust_env",
    "SHUTDOWN_TIMEOUT": "shutdown_timeout",
    "ROBOTSTXT_OBEY": "robotstxt_obey",
    "ROBOTSTXT_CACHE_TTL": "robotstxt_cache_ttl",
    "DOWNLOADER_MIDDLEWARES": "downloader_middlewares",
    "DOWNLOADER": "downloader",
    "SPIDER_MIDDLEWARES": "spider_middlewares",
    "SPIDER_MODULES": "spider_modules",
    "ITEM_PIPELINES": "item_pipelines",
    "RESOURCE_RETRIES": "resource_retries",
    "MP_START_METHOD": "mp_start_method",
    "PROCESS_STATS_INTERVAL": "process_stats_interval",
    "NEWSPIDER_MODULE": "newspider_module",
    "LOG_ENABLED": "log_enabled",
    "LOG_FILE": "log_file",
    "LOG_FILE_APPEND": "log_file_append",
    "LOG_FORMAT": "log_format",
    "LOG_DATEFORMAT": "log_dateformat",
    "LOG_ENCODING": "log_encoding",
    "LOG_LEVEL": "log_level",
    "LOG_LEVELS": "log_levels",
    "LOG_SHORT_NAMES": "log_short_names",
    "LOG_STDOUT": "log_stdout",
    "LOG_INSTALL_ROOT_HANDLER": "log_install_root_handler",
    "LOG_FORMATTER": "log_formatter",
    "STATS_INTERVAL": "stats_interval",
    "STATS_EXPORTERS": "stats_exporters",
}

# Removed in 0.3.0; rejected explicitly so stale projects fail loudly instead
# of silently falling back to in-memory queues.
_RETIRED_SETTINGS = {
    "QUEUE_BACKEND": "the queue backend is chosen from the execution mode; "
    "remove QUEUE_BACKEND",
    "REDIS_URL": "Redis queues were removed in 0.3.0; remove REDIS_URL",
    "REDIS_KEY": "Redis queues were removed in 0.3.0; remove REDIS_KEY",
    "VISIBILITY_TIMEOUT": "use INFLIGHT_TIMEOUT instead of VISIBILITY_TIMEOUT",
    "PURSER_MODE": "purser_mode was removed in 0.4.0; return the facade from "
    "start_resources(*, mode) instead",
}

_MISSING = object()


def _normalize_key(name: Any) -> str:
    key = str(name)
    return _ALIASES.get(key.upper(), key)


@functools.lru_cache(maxsize=1)
def _field_names() -> tuple[str, ...]:
    return tuple(
        item.name for item in fields(Settings) if not item.name.startswith("_")
    )


def _settings_module_from_config(
    path: str | os.PathLike[str] = DEFAULT_CONFIG_FILE,
) -> str | None:
    config_path = Path(path)
    if not config_path.is_file():
        return None
    return settings_module_from_config(config_path)


def _locate_config_file(
    config_file: str | os.PathLike[str] | None,
    search_parents: bool,
) -> Path | None:
    if config_file is None:
        return None
    path = Path(config_file)
    if search_parents and path == Path(DEFAULT_CONFIG_FILE):
        return find_config_file(filename=DEFAULT_CONFIG_FILE)
    return path if path.is_file() else None


def coerce_log_level(value: Any) -> int:
    """Translate a level name, numeric string or int into a logging level."""

    if isinstance(value, bool):
        raise ConfigError(f"unknown log level: {value!r}")
    if isinstance(value, int):
        return value
    text = str(value).strip().upper()
    if text.isdigit():
        return int(text)
    level = logging.getLevelName(text)
    if not isinstance(level, int):
        raise ConfigError(f"unknown log level: {value!r}")
    return level


def _module_values(module: str | ModuleType) -> dict[str, Any]:
    if isinstance(module, str):
        module = importlib.import_module(module)
    return {
        name: getattr(module, name)
        for name in dir(module)
        if name.isupper() and not name.startswith("_")
    }


@dataclass(init=False)
class Settings:
    """Runtime settings with Scrapy-like layering and access helpers.

    The dataclass fields are the framework's known configuration. Unknown
    keys are kept as extras so extensions can store their own settings without
    changing this class. ``Settings`` is a mutable mapping-like object while
    the engine is being configured; callers should use ``set()``/``update()``
    so explicit-value tracking keeps layering predictable.
    """

    name: str = _defaults.NAME
    workers: int = _defaults.WORKERS
    idle_timeout: float = _defaults.IDLE_TIMEOUT
    keep_alive: bool = _defaults.KEEP_ALIVE

    queue_order: QueueOrder = _defaults.QUEUE_ORDER
    claim_poll_interval: float = _defaults.CLAIM_POLL_INTERVAL
    inflight_timeout: float = _defaults.INFLIGHT_TIMEOUT

    task_max_retries: int = _defaults.TASK_MAX_RETRIES
    task_retry_delay: float = _defaults.TASK_RETRY_DELAY
    task_seed_high_watermark: int = _defaults.TASK_SEED_HIGH_WATERMARK
    task_dedup_ttl: float = _defaults.TASK_DEDUP_TTL
    task_dedup_capacity: int = _defaults.TASK_DEDUP_CAPACITY
    request_high_watermark: int = _defaults.REQUEST_HIGH_WATERMARK
    request_max_retries: int = _defaults.REQUEST_MAX_RETRIES
    request_retry_delay: float = _defaults.REQUEST_RETRY_DELAY
    request_retry_http_codes: tuple[int, ...] = _defaults.REQUEST_RETRY_HTTP_CODES
    request_retry_priority_adjust: int = _defaults.REQUEST_RETRY_PRIORITY_ADJUST
    request_retry_max_delay: float = _defaults.REQUEST_RETRY_MAX_DELAY
    request_dedup_ttl: float = _defaults.REQUEST_DEDUP_TTL
    request_dedup_capacity: int = _defaults.REQUEST_DEDUP_CAPACITY
    download_timeout: float = _defaults.DOWNLOAD_TIMEOUT
    download_delay: float = _defaults.DOWNLOAD_DELAY
    randomize_download_delay: bool = _defaults.RANDOMIZE_DOWNLOAD_DELAY
    concurrent_requests_per_domain: int = _defaults.CONCURRENT_REQUESTS_PER_DOMAIN
    autothrottle_enabled: bool = _defaults.AUTOTHROTTLE_ENABLED
    autothrottle_start_delay: float = _defaults.AUTOTHROTTLE_START_DELAY
    autothrottle_max_delay: float = _defaults.AUTOTHROTTLE_MAX_DELAY
    callback_exceptions_fatal: bool = _defaults.CALLBACK_EXCEPTIONS_FATAL
    user_agent: str = _defaults.USER_AGENT
    trust_env: bool = _defaults.TRUST_ENV
    shutdown_timeout: float = _defaults.SHUTDOWN_TIMEOUT
    worker_restart_limit: int = _defaults.WORKER_RESTART_LIMIT
    robotstxt_obey: bool = _defaults.ROBOTSTXT_OBEY
    robotstxt_cache_ttl: float = _defaults.ROBOTSTXT_CACHE_TTL

    feed_output: str | None = _defaults.FEED_OUTPUT
    feed_format: str | None = _defaults.FEED_FORMAT
    feed_append: bool = _defaults.FEED_APPEND
    feed_encoding: str = _defaults.FEED_ENCODING
    feed_temp_dir: str | None = _defaults.FEED_TEMP_DIR

    downloader_middlewares: Any = _defaults.DOWNLOADER_MIDDLEWARES
    downloader: Any = _defaults.DOWNLOADER
    spider_middlewares: Any = _defaults.SPIDER_MIDDLEWARES
    item_pipelines: Any = _defaults.ITEM_PIPELINES
    spider_modules: Any = _defaults.SPIDER_MODULES
    newspider_module: str | None = _defaults.NEWSPIDER_MODULE

    resource_retries: int = _defaults.RESOURCE_RETRIES

    mp_start_method: str = _defaults.MP_START_METHOD
    process_stats_interval: float = _defaults.PROCESS_STATS_INTERVAL

    log_enabled: bool = _defaults.LOG_ENABLED
    log_file: str | None = _defaults.LOG_FILE
    log_file_append: bool = _defaults.LOG_FILE_APPEND
    log_format: str = _defaults.LOG_FORMAT
    log_dateformat: str = _defaults.LOG_DATEFORMAT
    log_encoding: str = _defaults.LOG_ENCODING
    log_level: str = _defaults.LOG_LEVEL
    log_levels: dict[str, str | int] = field(
        default_factory=lambda: dict(_defaults.LOG_LEVELS)
    )
    log_short_names: bool = _defaults.LOG_SHORT_NAMES
    log_stdout: bool = _defaults.LOG_STDOUT
    log_install_root_handler: bool = _defaults.LOG_INSTALL_ROOT_HANDLER
    log_formatter: str = _defaults.LOG_FORMATTER
    stats_interval: float = _defaults.STATS_INTERVAL
    stats_exporters: Any = _defaults.STATS_EXPORTERS

    _extra: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    _explicit: set[str] = field(default_factory=set, repr=False, compare=False)

    def __init__(self, **values: Any) -> None:
        for item in fields(type(self)):
            if item.name.startswith("_"):
                continue
            if item.default is not MISSING:
                setattr(self, item.name, item.default)
            elif item.default_factory is not MISSING:
                setattr(self, item.name, item.default_factory())
        object.__setattr__(self, "_extra", {})
        object.__setattr__(self, "_explicit", set())
        self.update(values)

    # -- Scrapy-like access ------------------------------------------------
    def get(self, name: str, default: Any = None) -> Any:
        key = _normalize_key(name)
        if key in _field_names():
            return getattr(self, key)
        if name in self._extra:
            return self._extra[name]
        if key in self._extra:
            return self._extra[key]
        return self._extra.get(key.upper(), default)

    def getint(self, name: str, default: int | None = None) -> int | None:
        value = self.get(name, default)
        if value is None:
            return None
        return int(value)

    def getfloat(self, name: str, default: float | None = None) -> float | None:
        value = self.get(name, default)
        if value is None:
            return None
        return float(value)

    def getbool(self, name: str, default: bool | None = None) -> bool | None:
        value = self.get(name, default)
        if value is None:
            return None
        if isinstance(value, str):
            return value.strip().lower() in ("1", "true", "yes", "on")
        return bool(value)

    def getlist(self, name: str, default: Any = None) -> list[Any]:
        value = self.get(name, default)
        if value is None:
            return []
        if isinstance(value, str):
            return [item.strip() for item in value.split(",") if item.strip()]
        if isinstance(value, (list, tuple, set, frozenset)):
            return list(value)
        return [value]

    def getdict(self, name: str, default: Any = None) -> dict[str, Any]:
        value = self.get(name, default)
        if value is None:
            return {}
        if isinstance(value, Mapping):
            return dict(value)
        if isinstance(value, str):
            return dict(json.loads(value))
        raise TypeError(f"setting {name!r} is not a mapping")

    def set(self, name: str, value: Any) -> Settings:
        key = _normalize_key(name)
        if key in _field_names():
            setattr(self, key, value)
        else:
            # Unknown keys are case-insensitive and stored uppercased.
            self._extra[str(key).upper()] = value
        self._explicit.add(key)
        return self

    def update(self, values: Mapping[str, Any] | Settings | None = None, **kwargs: Any) -> Settings:
        if values is not None:
            source = values.to_dict() if isinstance(values, Settings) else values
            for key, value in dict(source).items():
                self.set(str(key), value)
        for key, value in kwargs.items():
            self.set(key, value)
        return self

    def setdefault(self, name: str, default: Any) -> Any:
        value = self.get(name, _MISSING)
        if value is _MISSING:
            self.set(name, default)
            return default
        return value

    def setdict(self, values: Mapping[str, Any]) -> Settings:
        return self.update(values)

    def setmodule(self, module: str | ModuleType) -> Settings:
        return self.update(_module_values(module))

    def merge(
        self,
        source: Mapping[str, Any] | Settings | None,
        *,
        label: str = "settings",
    ) -> Settings:
        """Overlay a mapping or another ``Settings`` object on top of this one."""

        if source is None:
            return self
        if isinstance(source, Settings):
            return self.update(source.explicit_values())
        if isinstance(source, Mapping):
            return self.update(source)
        raise ConfigError(f"{label} must be a Settings object or a mapping")

    def explicit_values(self) -> dict[str, Any]:
        result = {
            name: getattr(self, name)
            for name in self._explicit
            if name in _field_names()
        }
        result.update(self._extra)
        return result

    def to_dict(self) -> dict[str, Any]:
        result = {name: getattr(self, name) for name in _field_names()}
        result.update(self._extra)
        return result

    def keys(self) -> list[str]:
        return list(_field_names()) + [key for key in self._extra if key not in _field_names()]

    def items(self) -> Iterator[tuple[str, Any]]:
        for key in self.keys():
            yield key, self.get(key)

    def copy(self) -> Settings:
        return self.replace()

    def replace(self, **changes: Any) -> Settings:
        new = shallow_copy(self)
        object.__setattr__(new, "_extra", dict(self._extra))
        object.__setattr__(new, "_explicit", set(self._explicit))
        object.__setattr__(new, "log_levels", dict(self.log_levels))
        new.update(changes)
        return new

    def __getitem__(self, name: str) -> Any:
        value = self.get(name, _MISSING)
        if value is _MISSING:
            raise KeyError(name)
        return value

    def __setitem__(self, name: str, value: Any) -> None:
        self.set(name, value)

    def __contains__(self, name: object) -> bool:
        if not isinstance(name, str):
            return False
        return (
            _normalize_key(name) in _field_names()
            or name in self._extra
            or name.upper() in self._extra
        )

    def __iter__(self) -> Iterator[str]:
        return iter(self.keys())

    # -- validation / construction ----------------------------------------
    def validate(self) -> None:
        if any(str(key).upper() in ("MODE", "PCRAWL_MODE") for key in self._extra):
            raise ConfigError(
                "execution mode is a CrawlerEngine argument; pass mode= to "
                "CrawlerEngine or --mode on the CLI, and remove MODE/mode "
                "from settings"
            )
        for key in self._extra:
            retired = _RETIRED_SETTINGS.get(str(key).upper())
            if retired is not None:
                raise ConfigError(retired)
        if self.queue_order not in ("fifo", "priority"):
            raise ConfigError(f"unknown queue_order: {self.queue_order!r}")
        if self.resource_retries < 0:
            raise ConfigError("resource_retries must be >= 0")
        if self.workers < 1:
            raise ConfigError("workers must be >= 1")
        if self.task_max_retries < 0:
            raise ConfigError("task_max_retries must be >= 0")
        if self.task_seed_high_watermark < 0:
            raise ConfigError("task_seed_high_watermark must be >= 0")
        if self.task_dedup_ttl < 0:
            raise ConfigError("task_dedup_ttl must be >= 0 (0 disables dedup)")
        if self.task_dedup_capacity < 0:
            raise ConfigError("task_dedup_capacity must be >= 0")
        if self.request_high_watermark < 0:
            raise ConfigError("request_high_watermark must be >= 0")
        if self.request_max_retries < 0:
            raise ConfigError("request_max_retries must be >= 0")
        if self.request_retry_delay < 0:
            raise ConfigError("request_retry_delay must be >= 0")
        if self.request_retry_max_delay < self.request_retry_delay:
            raise ConfigError(
                "request_retry_max_delay must be >= request_retry_delay"
            )
        if self.request_dedup_ttl < 0:
            raise ConfigError("request_dedup_ttl must be >= 0")
        if self.request_dedup_capacity < 0:
            raise ConfigError("request_dedup_capacity must be >= 0")
        if self.inflight_timeout <= 0:
            raise ConfigError("inflight_timeout must be > 0")
        if self.download_delay < 0:
            raise ConfigError("download_delay must be >= 0")
        if self.concurrent_requests_per_domain < 0:
            raise ConfigError("concurrent_requests_per_domain must be >= 0")
        if self.autothrottle_start_delay < 0:
            raise ConfigError("autothrottle_start_delay must be >= 0")
        if self.autothrottle_max_delay < self.autothrottle_start_delay:
            raise ConfigError(
                "autothrottle_max_delay must be >= autothrottle_start_delay"
            )
        if self.worker_restart_limit < 0:
            raise ConfigError("worker_restart_limit must be >= 0")
        if self.robotstxt_cache_ttl < 0:
            raise ConfigError("robotstxt_cache_ttl must be >= 0")
        if self.process_stats_interval <= 0:
            raise ConfigError("process_stats_interval must be > 0")
        if not str(self.feed_encoding).strip():
            raise ConfigError("feed_encoding must not be empty")
        coerce_log_level(self.log_level)
        if float(self.stats_interval) < 0:
            raise ConfigError("stats_interval must be >= 0")

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Settings:
        return cls(**dict(data))

    @classmethod
    def from_module(
        cls,
        module: str | ModuleType,
        *,
        base: Settings | None = None,
    ) -> Settings:
        settings = base.copy() if isinstance(base, Settings) else cls()
        settings.update(_module_values(module))
        return settings

    @classmethod
    def load(
        cls,
        settings_module: str | ModuleType | None = None,
        *,
        overrides: Mapping[str, Any] | Settings | None = None,
        base: Settings | None = None,
        use_env: bool = True,
        config_file: str | os.PathLike[str] | None = DEFAULT_CONFIG_FILE,
        search_parents: bool = True,
    ) -> Settings:
        """Load defaults, project settings, then explicit overrides.

        Project settings come from ``settings_module``, else
        ``PCRAWL_SETTINGS_MODULE``, else the ``[settings] default`` value in
        ``pcrawl.cfg``. The default config file is searched from the current
        directory upwards; pass an explicit path or ``config_file=None`` to
        control that. Only uppercase names are read from a module.
        """

        settings = base.copy() if isinstance(base, Settings) else cls()
        module = settings_module
        if module is None and use_env:
            module = os.environ.get(ENV_SETTINGS_MODULE) or None
        if module is None:
            config_path = _locate_config_file(config_file, search_parents)
            if config_path is not None:
                module = _settings_module_from_config(config_path) or None
        if module is not None:
            settings.update(_module_values(module))
        if overrides is not None:
            values = overrides.explicit_values() if isinstance(overrides, Settings) else overrides
            settings.update(values)
        return settings
