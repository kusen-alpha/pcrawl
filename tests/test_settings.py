from __future__ import annotations

import sys
from types import ModuleType

import pytest

from pcrawl import (
    ConfigError,
    Item,
    Request,
    Response,
    Spider,
    SyncSpider,
)
from pcrawl.cli import _setting_overrides, build_parser
from pcrawl.engine import CrawlerEngine
from pcrawl.middleware import DownloaderMiddlewareManager
from pcrawl.pipeline import PipelineManager
from pcrawl.settings import Settings
from pcrawl.utils import Caller


class SettingsSpider(Spider):
    name = "settings-spider"
    custom_settings = {
        "CONCURRENT_REQUESTS": 7,
        "USER_AGENT": "settings-spider/1.0",
    }


class LegacySettingsSpider(Spider):
    name = "legacy-settings-spider"
    settings = Settings(workers=3)


def _project_module() -> ModuleType:
    module = ModuleType("pcrawl_test_project_settings")
    module.CONCURRENT_REQUESTS = 5
    module.DOWNLOAD_TIMEOUT = 9
    module.CUSTOM_EXTENSION_KEY = {"enabled": True}
    return module


def test_settings_support_scrapy_accessors_and_extra_keys() -> None:
    settings = Settings(
        DOWNLOAD_TIMEOUT=7,
        RETRY_TIMES=4,
        QUEUE_ORDER="priority",
        CUSTOM_EXTENSION_KEY={"enabled": True},
        KEEP_ALIVE=True,
    )

    assert settings.download_timeout == 7
    assert settings.queue_order == "priority"
    assert settings.request_max_retries == 4
    assert settings.getint("DOWNLOAD_TIMEOUT") == 7
    assert settings.getbool("KEEP_ALIVE") is True
    assert settings.getdict("CUSTOM_EXTENSION_KEY") == {"enabled": True}
    assert settings["CONCURRENT_REQUESTS"] == 1

    settings["CONCURRENT_REQUESTS"] = 12
    assert settings.workers == 12
    assert "concurrent_requests" in settings
    assert settings.get("MISSING", "fallback") == "fallback"


def test_settings_loads_project_module_and_config_file(tmp_path, monkeypatch) -> None:
    module = _project_module()
    monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.delenv("PCRAWL_SETTINGS_MODULE", raising=False)
    config = tmp_path / "pcrawl.cfg"
    config.write_text("[settings]\ndefault = pcrawl_test_project_settings\n", encoding="utf-8")

    settings = Settings.load(config_file=config)

    assert settings.workers == 5
    assert settings.download_timeout == 9
    assert settings.getdict("CUSTOM_EXTENSION_KEY") == {"enabled": True}


def test_engine_layers_project_spider_and_explicit_settings() -> None:
    project = _project_module()

    engine = CrawlerEngine(SettingsSpider, settings_module=project)

    assert engine.settings.workers == 7
    assert engine.settings.user_agent == "settings-spider/1.0"
    assert engine.settings.download_timeout == 9
    assert engine.spider.settings is engine.settings

    overridden = CrawlerEngine(
        SettingsSpider,
        {"CONCURRENT_REQUESTS": 11},
        settings_module=project,
    )
    assert overridden.settings.workers == 11


def test_spider_settings_attribute_is_rejected() -> None:
    project = _project_module()

    with pytest.raises(ConfigError, match="custom_settings"):
        CrawlerEngine(LegacySettingsSpider, settings_module=project)


def test_syntax_and_mode_are_separate_axes() -> None:
    assert CrawlerEngine(Spider).syntax == "async"
    assert CrawlerEngine(SyncSpider).syntax == "sync"
    assert CrawlerEngine(Spider).mode == "inline"
    assert CrawlerEngine(SyncSpider, mode="thread").mode == "thread"
    assert CrawlerEngine(Spider, mode="process").mode == "process"


def test_execution_mode_cannot_be_configured_through_settings() -> None:
    with pytest.raises(ConfigError):
        CrawlerEngine(Spider, {"MODE": "inline"})
    with pytest.raises(ConfigError):
        CrawlerEngine(Spider, Settings(mode="async"))

    project = ModuleType("pcrawl_preset_settings")
    project.MODE = "thread"
    with pytest.raises(ConfigError):
        CrawlerEngine(Spider, settings_module=project)

    class CustomModeSpider(Spider):
        custom_settings = {"MODE": "inline"}

    with pytest.raises(ConfigError):
        CrawlerEngine(CustomModeSpider)


def test_retired_purser_mode_setting_is_rejected() -> None:
    with pytest.raises(ConfigError, match="purser_mode was removed"):
        Settings(purser_mode="embedded").validate()
    with pytest.raises(ConfigError, match="purser_mode was removed"):
        Settings(PURSER_MODE="embedded").validate()


@pytest.mark.asyncio
async def test_middleware_and_pipeline_priorities() -> None:
    calls: list[str] = []

    class FirstMiddleware:
        async def process_request(self, request, spider, ctx):
            calls.append("first-request")

        async def process_response(self, request, response, spider, ctx):
            calls.append("first-response")
            return response

    class SecondMiddleware:
        async def process_request(self, request, spider, ctx):
            calls.append("second-request")

        async def process_response(self, request, response, spider, ctx):
            calls.append("second-response")
            return response

    class FirstPipeline:
        async def process_item(self, item, spider, ctx):
            calls.append("first-pipeline")
            return item

    class SecondPipeline:
        async def process_item(self, item, spider, ctx):
            calls.append("second-pipeline")
            return item

    settings = Settings(
        DOWNLOADER_MIDDLEWARES={FirstMiddleware: 200, SecondMiddleware: 100},
        ITEM_PIPELINES={FirstPipeline: 200, SecondPipeline: 100},
    )
    request = Request("http://example.com/")
    response = Response(request.url, 200, {}, b"ok", request)

    middleware = DownloaderMiddlewareManager(settings, Caller("async"))
    await middleware.process_request(request, None, None)
    await middleware.process_response(request, response, None, None)
    pipeline = PipelineManager(settings, Caller("async"))
    await pipeline.process_item(Item(value=1), None, None)

    assert calls == [
        "second-request",
        "first-request",
        "first-response",
        "second-response",
        "second-pipeline",
        "first-pipeline",
    ]


def test_cli_set_overrides() -> None:
    parser = build_parser()
    args = parser.parse_args(
        [
            "crawl",
            "simple-http",
            "-s",
            "CONCURRENT_REQUESTS=4",
            "-s",
            "KEEP_ALIVE=true",
            "-s",
            "CUSTOM_EXTENSION_KEY={'enabled': True}",
        ]
    )

    changes = _setting_overrides(args, parser)

    assert changes["CONCURRENT_REQUESTS"] == 4
    assert changes["KEEP_ALIVE"] is True
    assert changes["CUSTOM_EXTENSION_KEY"] == {"enabled": True}


def test_default_settings_cover_every_settings_field() -> None:
    from pcrawl import default_settings as defaults
    from pcrawl.settings import _field_names, _normalize_key

    constants = {
        _normalize_key(name)
        for name in dir(defaults)
        if name.isupper() and not name.startswith("_")
    }

    assert set(_field_names()) == constants


def test_log_aliases_and_defaults() -> None:
    settings = Settings(
        LOG_LEVEL="debug",
        LOG_FILE="run.log",
        LOG_SHORT_NAMES=True,
        NEWSPIDER_MODULE="project.spiders",
    )

    assert settings.log_level == "debug"
    assert settings.log_file == "run.log"
    assert settings.log_short_names is True
    assert settings.newspider_module == "project.spiders"
    assert settings.get("LOG_ENABLED") is True
    assert settings.get("LOG_FORMATTER") == "pcrawl.logformatter:LogFormatter"


def test_invalid_log_settings_are_rejected() -> None:
    with pytest.raises(ConfigError, match="unknown log level"):
        Settings(LOG_LEVEL="verbose").validate()
    with pytest.raises(ConfigError, match="stats_interval"):
        Settings(stats_interval=-1).validate()


def test_retired_queue_settings_are_rejected() -> None:
    with pytest.raises(ConfigError, match="QUEUE_BACKEND"):
        Settings(QUEUE_BACKEND="memory").validate()
    with pytest.raises(ConfigError, match="Redis queues were removed"):
        Settings(REDIS_URL="redis://localhost/0").validate()
    with pytest.raises(ConfigError, match="INFLIGHT_TIMEOUT"):
        Settings(VISIBILITY_TIMEOUT=10).validate()


def test_inflight_and_dedup_settings_are_validated() -> None:
    with pytest.raises(ConfigError, match="inflight_timeout"):
        Settings(inflight_timeout=0).validate()
    with pytest.raises(ConfigError, match="request_dedup_capacity"):
        Settings(request_dedup_capacity=-1).validate()
    with pytest.raises(ConfigError, match="task_dedup_ttl"):
        Settings(task_dedup_ttl=-1).validate()
    with pytest.raises(ConfigError, match="task_dedup_capacity"):
        Settings(task_dedup_capacity=-1).validate()
    with pytest.raises(ConfigError, match="robotstxt_cache_ttl"):
        Settings(robotstxt_cache_ttl=-1).validate()


def test_replace_copies_mutable_log_levels() -> None:
    settings = Settings(LOG_LEVELS={"httpx": "DEBUG"})

    copy = settings.replace()
    copy.log_levels["redis"] = "ERROR"

    assert settings.log_levels == {"httpx": "DEBUG"}
    assert copy.log_levels == {"httpx": "DEBUG", "redis": "ERROR"}


def test_merge_overlays_mapping_and_settings_objects() -> None:
    settings = Settings(workers=2)

    settings.merge({"WORKERS": 5, "custom": 1})
    assert settings.workers == 5
    assert settings.get("custom") == 1

    settings.merge(Settings(workers=8), label="test")
    assert settings.workers == 8

    with pytest.raises(ConfigError, match="must be a Settings object"):
        settings.merge(3, label="bad")
