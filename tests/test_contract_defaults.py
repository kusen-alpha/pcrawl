from __future__ import annotations

from pcrawl import (
    DownloaderMiddleware,
    ItemPipeline,
    Request,
    Settings,
    SpiderMiddleware,
)
from pcrawl.protocols import DownloaderMiddleware as DownloaderMiddlewareProtocol


def test_settings_extra_keys_are_case_insensitive():
    settings = Settings(MY_FLAG=1, AcRoNyM="x")

    assert settings["my_flag"] == 1
    assert settings.get("MY_FLAG") == 1
    assert "My_Flag" in settings
    assert settings["acronym"] == "x"


def test_component_protocols_are_runtime_checkable():
    class Pipeline:
        def process_item(self, item, spider, ctx):
            return item

    class Middleware:
        def process_request(self, request, spider, ctx):
            return None

        def process_response(self, request, response, spider, ctx):
            return response

    class SpiderMiddlewareImpl:
        def process_task(self, task, spider, ctx):
            return task

        def process_item(self, item, spider, ctx):
            return item

    request = Request("http://example.com/a")
    assert isinstance(Pipeline(), ItemPipeline)
    assert isinstance(Middleware(), DownloaderMiddleware)
    assert isinstance(Middleware(), DownloaderMiddlewareProtocol)
    assert isinstance(SpiderMiddlewareImpl(), SpiderMiddleware)
    assert not isinstance(request, ItemPipeline)
