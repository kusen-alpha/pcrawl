from __future__ import annotations

import logging

import pytest

from pcrawl import Request, Response, Spider, Stats
from pcrawl.exceptions import ConfigError
from pcrawl.log import (
    LogCounterHandler,
    SpiderLoggerAdapter,
    configure_logging,
    get_root_logger_handler,
    log_stats,
    logformatter_adapter,
)
from pcrawl.logformatter import LogFormatter
from pcrawl.settings import Settings


def test_log_file_handler_appends_or_truncates(tmp_path) -> None:
    log_file = tmp_path / "run.log"
    settings = Settings(LOG_FILE=str(log_file), LOG_LEVEL="INFO")

    configure_logging(settings)
    logging.getLogger("pcrawl.test").info("first")
    assert "first" in log_file.read_text(encoding="utf-8")

    configure_logging(settings)
    logging.getLogger("pcrawl.test").info("second")
    text = log_file.read_text(encoding="utf-8")
    assert "first" in text and "second" in text

    configure_logging(Settings(LOG_FILE=str(log_file), LOG_FILE_APPEND=False))
    logging.getLogger("pcrawl.test").info("third")
    text = log_file.read_text(encoding="utf-8")
    assert "third" in text and "first" not in text


def test_log_disabled_installs_null_handler() -> None:
    configure_logging(Settings(LOG_ENABLED=False))

    assert isinstance(get_root_logger_handler(), logging.NullHandler)


def test_root_handler_can_be_disabled() -> None:
    configure_logging(Settings(), install_root_handler=False)

    assert get_root_logger_handler() is None


def test_log_format_defaults_spider_to_dash(tmp_path) -> None:
    log_file = tmp_path / "run.log"
    configure_logging(
        Settings(LOG_FILE=str(log_file), LOG_FORMAT="%(spider)s %(message)s")
    )

    logging.getLogger("pcrawl.test").info("plain")
    logging.getLogger("pcrawl.test").info("tagged", extra={"spider": "sp"})

    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "- plain"
    assert lines[1] == "sp tagged"


def test_log_short_names_collapses_pcrawl_logger(tmp_path) -> None:
    log_file = tmp_path / "run.log"
    configure_logging(
        Settings(
            LOG_FILE=str(log_file),
            LOG_FORMAT="%(name)s %(message)s",
            LOG_SHORT_NAMES=True,
        )
    )

    logging.getLogger("pcrawl.engine").info("short")

    assert log_file.read_text(encoding="utf-8").strip() == "pcrawl short"


def test_log_levels_configure_third_party_loggers() -> None:
    configure_logging(Settings(LOG_LEVELS={"httpx": "DEBUG"}))

    assert logging.getLogger("httpx").getEffectiveLevel() == logging.DEBUG


def test_invalid_log_level_is_rejected() -> None:
    with pytest.raises(ConfigError, match="unknown log level"):
        Settings(LOG_LEVEL="NOPE").validate()


def test_spider_logger_adds_spider_field(caplog) -> None:
    caplog.set_level(logging.INFO, logger="pcrawl.spider.named")

    spider = Spider()
    spider.name = "named"
    spider.logger.info("hello")

    assert isinstance(spider.logger, SpiderLoggerAdapter)
    assert caplog.records[-1].spider == "named"


def test_log_counter_handler_counts_levels() -> None:
    stats = Stats()
    handler = LogCounterHandler(stats)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        logging.getLogger("pcrawl.counter").warning("counted")
    finally:
        root.removeHandler(handler)

    assert stats.get("log_count/WARNING") == 1


def test_logformatter_crawled_and_dropped_records() -> None:
    request = Request("http://example.com/page", meta={"referer": "http://ref/"})
    response = Response(request.url, 200, {}, b"ok", request)
    formatter = LogFormatter()

    crawled = formatter.crawled(request, response, None)
    assert crawled["level"] == logging.DEBUG
    assert crawled["args"] == {
        "status": 200,
        "request": "http://example.com/page",
        "referer": "http://ref/",
    }

    dropped = formatter.dropped(request, None, Response(request.url, 500, {}, b"", request), None)
    assert dropped["level"] == logging.WARNING
    assert dropped["args"]["exception"] == "HTTP 500"

    failure = formatter.dropped(request, RuntimeError("boom"), None, None)
    assert str(failure["args"]["exception"]) == "boom"


def test_logformatter_adapter_builds_log_args() -> None:
    assert logformatter_adapter({"level": 10, "msg": "m"}) == (10, "m")
    assert logformatter_adapter({"level": 10, "msg": "%s", "args": ("x",)}) == (
        10,
        "%s",
        "x",
    )
    assert logformatter_adapter(
        {"level": 10, "msg": "%(a)s", "args": {"a": 1}}
    ) == (10, "%(a)s", {"a": 1})


def test_log_stats_reports_counters(caplog) -> None:
    caplog.set_level(logging.INFO, logger="pcrawl.log")
    stats = Stats()
    stats.inc("request_received", 3)
    stats.inc("item_scraped", 2)
    stats.inc("request_retried", 1)
    stats.inc("request_dropped", 4)

    spider = Spider()
    spider.name = "stats-spider"
    log_stats(stats, spider)

    record = caplog.records[-1]
    assert "(retries: 1, dropped: 4)" in record.getMessage()
    assert record.spider == "stats-spider"


def test_log_stdout_redirects_and_restores(tmp_path) -> None:
    import sys

    original = sys.stdout
    log_file = tmp_path / "stdout.log"
    configure_logging(Settings(LOG_FILE=str(log_file), LOG_STDOUT=True))
    try:
        print("captured line")
    finally:
        from pcrawl.log import uninstall_stdout_logger

        uninstall_stdout_logger()

    assert sys.stdout is original
    assert "captured line" in log_file.read_text(encoding="utf-8")
