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


class _CountServer:
    def __init__(self, status: int = 200) -> None:
        outer = self
        self.requests = 0

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests += 1
                body = b"ok"
                self.send_response(status)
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


def test_custom_start_tasks_take_precedence_over_start_urls():
    with _CountServer() as server:

        class SeedOnceSpider(Spider):
            name = "seed-once"
            start_urls = (server.base_url + "/a", server.base_url + "/b")

            async def start_tasks(self):
                yield Task(payload={"url": server.base_url + "/only"})

            async def start_requests(self, task, ctx):
                yield Request(task.payload["url"], callback="parse")

            async def parse(self, response):
                yield Item(url=response.url)

        stats = CrawlerEngine(SeedOnceSpider, _fast_settings()).run()

    assert server.requests == 1
    assert stats["item_scraped"] == 1
    assert stats["task_received"] == 1
    assert stats["request_received"] == 1


def test_each_start_requests_call_receives_its_own_task():
    class TwoTasksSpider(Spider):
        name = "two-tasks"

        async def start_tasks(self):
            yield Task(payload={"index": 0})
            yield Task(payload={"index": 1})

        async def start_requests(self, task, ctx):
            assert ctx is not None
            yield Item(index=task.payload["index"])

    stats = CrawlerEngine(TwoTasksSpider, _fast_settings()).run()
    assert stats["task_received"] == 2
    assert stats["item_scraped"] == 2


def test_streaming_seed_feeds_workers_before_start_tasks_finishes():
    events: list[str] = []
    import asyncio

    class StreamingSpider(Spider):
        name = "streaming-seed"

        async def start_tasks(self):
            events.append("seed-1")
            yield Task(payload={"index": 0})
            await asyncio.sleep(0.3)
            events.append("seed-2")
            yield Task(payload={"index": 1})

        async def start_requests(self, task, ctx):
            events.append(f"run-{task.payload['index']}")
            yield Item(index=task.payload["index"])

    stats = CrawlerEngine(StreamingSpider, _fast_settings()).run()

    assert stats["task_received"] == 2
    assert stats["item_scraped"] == 2
    assert events.index("run-0") < events.index("seed-2")


def test_streaming_seed_applies_backpressure_without_losing_tasks():
    class BulkSpider(Spider):
        name = "bulk-seed"
        count = 60

        async def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        async def start_requests(self, task, ctx):
            yield Item(index=task.payload["index"])

    stats = CrawlerEngine(
        BulkSpider,
        _fast_settings(task_seed_high_watermark=8),
    ).run()

    assert stats["task_received"] == BulkSpider.count
    assert stats["task_succeeded"] == BulkSpider.count
    assert stats["item_scraped"] == BulkSpider.count


def test_start_tasks_error_surfaces_from_run():
    class BrokenSeedSpider(Spider):
        name = "broken-seed"

        async def start_tasks(self):
            yield Task(payload={})
            raise RuntimeError("seed boom")

        async def start_requests(self, task, ctx):
            yield Item(ok=True)

    with pytest.raises(RuntimeError, match="seed boom"):
        CrawlerEngine(BrokenSeedSpider, _fast_settings()).run()
