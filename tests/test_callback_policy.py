from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pcrawl import (
    CrawlerEngine,
    Item,
    Request,
    Settings,
    Spider,
    Task,
)


class _Server:
    def __init__(self) -> None:
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = b"ok"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return None

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)


def _fast_settings(**extra) -> Settings:
    values = {
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
    }
    values.update(extra)
    return Settings(**values)


def _make_spider(server):
    class CallbackSpider(Spider):
        name = "callback-policy"

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            yield Request(server.base_url + "/bad", callback="boom")
            yield Request(server.base_url + "/good", callback="parse_ok")

        async def boom(self, response):
            raise RuntimeError("bad parse")

        async def parse_ok(self, response):
            yield Item(ok=True)

    return CallbackSpider


def test_callback_exception_is_non_fatal_by_default():
    with _Server() as server:
        stats = CrawlerEngine(_make_spider(server), _fast_settings()).run()

    assert stats["request_failed"] == 1
    assert stats["request_succeeded"] == 1
    assert stats["item_scraped"] == 1


def test_callback_exception_can_be_fatal():
    with _Server() as server:
        spider = _make_spider(server)
        with pytest.raises(RuntimeError, match="bad parse"):
            CrawlerEngine(
                spider,
                _fast_settings(callback_exceptions_fatal=True),
            ).run()


def test_spider_middleware_process_item_runs_before_pipelines():
    seen: list[str] = []

    class UpperMiddleware:
        async def process_item(self, item, spider, ctx):
            seen.append("middleware")
            return Item(label=str(item["label"]).upper())

    class EchoPipeline:
        async def process_item(self, item, spider, ctx):
            seen.append("pipeline")
            return item

    class ItemSpider(Spider):
        name = "spider-middleware-item"
        custom_settings = Settings(spider_middlewares=(UpperMiddleware,))

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            yield Item(label="lower")

    final: list[Item] = []

    class CollectPipeline:
        async def process_item(self, item, spider, ctx):
            final.append(item)
            return item

    stats = CrawlerEngine(
        ItemSpider,
        _fast_settings(item_pipelines=(EchoPipeline, CollectPipeline)),
    ).run()

    assert stats["item_scraped"] == 1
    assert final[0]["label"] == "LOWER"
    assert seen == ["middleware", "pipeline"]
