from __future__ import annotations

import logging
import pprint
import sys
from collections.abc import Mapping, MutableMapping
from logging.config import dictConfig
from typing import TYPE_CHECKING, Any

from .settings import Settings, coerce_log_level

logger = logging.getLogger(__name__)

DEFAULT_LOGGING: dict[str, Any] = {
    "version": 1,
    "disable_existing_loggers": False,
    "loggers": {
        "httpcore": {"level": "ERROR"},
        "httpx": {"level": "WARNING"},
        "redis": {"level": "WARNING"},
        "pcrawl": {"level": "DEBUG"},
    },
}


class TopLevelFormatter(logging.Filter):
    """Shorten ``pcrawl.*`` logger names to ``pcrawl`` on a handler.

    This cannot be attached to a single logger because filters do not apply to
    descendant loggers, so it belongs on the root handler.
    """

    def __init__(self, loggers: list[str] | None = None) -> None:
        super().__init__()
        self.loggers: list[str] = loggers or []

    def filter(self, record: logging.LogRecord) -> bool:
        if any(record.name.startswith(name + ".") for name in self.loggers):
            record.name = record.name.split(".", 1)[0]
        return True


class _SpiderRecordDefaultFilter(logging.Filter):
    """Default ``record.spider`` to ``"-"`` so ``%(spider)s`` always exists."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "spider"):
            record.spider = "-"
        return True


class StreamLogger:
    """Redirect ``sys.stdout`` writes to a logger."""

    def __init__(self, logger: logging.Logger, log_level: int = logging.INFO) -> None:
        self.logger = logger
        self.log_level = log_level

    def write(self, buf: str) -> None:
        for line in buf.rstrip().splitlines():
            self.logger.log(self.log_level, line.rstrip())

    def flush(self) -> None:
        for handler in self.logger.handlers:
            handler.flush()


class LogCounterHandler(logging.Handler):
    """Count log records per level into crawler stats."""

    def __init__(self, stats: Any, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.stats = stats

    def emit(self, record: logging.LogRecord) -> None:
        self.stats.inc(f"log_count/{record.levelname}")


if TYPE_CHECKING:
    _LoggerAdapterBase = logging.LoggerAdapter[logging.Logger]
else:
    _LoggerAdapterBase = logging.LoggerAdapter


class SpiderLoggerAdapter(_LoggerAdapterBase):
    def process(
        self, msg: str, kwargs: MutableMapping[str, Any]
    ) -> tuple[str, MutableMapping[str, Any]]:
        if isinstance(kwargs.get("extra"), MutableMapping):
            kwargs["extra"].update(self.extra)
        else:
            kwargs["extra"] = self.extra
        return msg, kwargs


def configure_logging(
    settings: Settings | Mapping[str, Any] | None = None,
    install_root_handler: bool | None = None,
) -> None:
    """Set logger levels, optional stdout redirection and the root handler."""

    if settings is None or isinstance(settings, Mapping):
        settings = Settings(**dict(settings or {}))

    _configure_logger_levels(settings)

    if settings.getbool("LOG_STDOUT"):
        install_stdout_logger()

    if install_root_handler is None:
        install_root_handler = bool(settings.getbool("LOG_INSTALL_ROOT_HANDLER"))
    if install_root_handler:
        install_root_logger_handler(settings)


def _configure_logger_levels(settings: Settings) -> None:
    loggers = DEFAULT_LOGGING["loggers"] | {
        name: {"level": level}
        for name, level in settings.getdict("LOG_LEVELS").items()
    }
    dictConfig(DEFAULT_LOGGING | {"loggers": loggers})


_root_handler: logging.Handler | None = None


def install_root_logger_handler(settings: Settings) -> logging.Handler:
    global _root_handler
    uninstall_root_logger_handler()
    logging.root.setLevel(logging.NOTSET)
    _root_handler = _get_handler(settings)
    logging.root.addHandler(_root_handler)
    return _root_handler


def uninstall_root_logger_handler() -> None:
    global _root_handler
    if _root_handler is None:
        return
    if _root_handler in logging.root.handlers:
        logging.root.removeHandler(_root_handler)
    _root_handler.close()
    _root_handler = None


def get_root_logger_handler() -> logging.Handler | None:
    return _root_handler


def _get_handler(settings: Settings) -> logging.Handler:
    filename = settings.get("LOG_FILE")
    handler: logging.Handler
    if not settings.getbool("LOG_ENABLED"):
        handler = logging.NullHandler()
    elif filename:
        mode = "a" if settings.getbool("LOG_FILE_APPEND") else "w"
        handler = logging.FileHandler(
            filename,
            mode=mode,
            encoding=settings.get("LOG_ENCODING"),
        )
    else:
        handler = logging.StreamHandler()

    handler.setFormatter(
        logging.Formatter(
            settings.get("LOG_FORMAT"),
            settings.get("LOG_DATEFORMAT"),
        )
    )
    handler.setLevel(coerce_log_level(settings.get("LOG_LEVEL")))
    handler.addFilter(_SpiderRecordDefaultFilter())
    if settings.getbool("LOG_SHORT_NAMES"):
        handler.addFilter(TopLevelFormatter(["pcrawl"]))
    return handler


_stdout_original: Any = None


def install_stdout_logger() -> None:
    global _stdout_original
    if _stdout_original is not None:
        return
    _stdout_original = sys.stdout
    sys.stdout = StreamLogger(logging.getLogger("stdout"))


def uninstall_stdout_logger() -> None:
    global _stdout_original
    if _stdout_original is None:
        return
    sys.stdout = _stdout_original
    _stdout_original = None


def logformatter_adapter(logkws: Mapping[str, Any]) -> tuple[Any, ...]:
    """Turn a ``LogFormatter`` result into ``logger.log`` positional arguments."""

    level = logkws.get("level", logging.INFO)
    message = logkws.get("msg") or ""
    args = logkws.get("args")
    if not args:
        return (level, message)
    if isinstance(args, tuple):
        return (level, message, *args)
    return (level, message, args)


def _extra_for(spider: Any) -> dict[str, str]:
    name = getattr(spider, "name", None) or type(spider).__name__
    return {"spider": str(name)}


def log_stats(stats: Any, spider: Any = None) -> None:
    msg = (
        "Crawled %(requests)d requests, scraped %(items)d items "
        "(retries: %(retries)d, dropped: %(dropped)d)"
    )
    args = {
        "requests": int(stats.get("request_received", 0)),
        "items": int(stats.get("item_scraped", 0)),
        "retries": int(stats.get("request_retried", 0)),
        "dropped": int(stats.get("request_dropped", 0)),
    }
    extra = _extra_for(spider) if spider is not None else None
    logger.info(msg, args, extra=extra)


def log_pcrawl_info(settings: Settings) -> None:
    from . import __version__

    logger.info(
        "pcrawl %(version)s started (bot: %(bot)s)",
        {"version": __version__, "bot": settings.get("NAME")},
    )
    overridden = settings.explicit_values()
    if overridden:
        logger.info(
            "Overridden settings:\n%(settings)s",
            {"settings": pprint.pformat(overridden, sort_dicts=False)},
        )
