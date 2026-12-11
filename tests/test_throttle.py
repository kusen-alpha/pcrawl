from __future__ import annotations

import asyncio
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pcrawl import CrawlerEngine, Item, Request, Settings, Spider, Task
from pcrawl.throttle import InLoopThrottle, _Token


def _fast_settings(**extra) -> Settings:
    values = {
        "idle_timeout": 0.2,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
    }
    values.update(extra)
    return Settings(**values)


def test_domain_throttle_applies_download_delay():
    async def scenario():
        throttle = InLoopThrottle(Settings(download_delay=0.05))
        started = time.monotonic()
        async with throttle.slot("example.com"):
            pass
        async with throttle.slot("example.com"):
            pass
        assert time.monotonic() - started >= 0.04

    asyncio.run(scenario())


def test_domain_throttle_autothrottle_backs_off_and_recovers():
    async def scenario():
        throttle = InLoopThrottle(
            Settings(
                autothrottle_enabled=True,
                autothrottle_start_delay=0.01,
                autothrottle_max_delay=0.1,
            )
        )
        state = throttle._state("example.com")
        token = _Token("example.com", state)
        assert state.delay == 0.01

        await throttle.record(token, 500)
        assert state.delay == 0.02
        await throttle.record(token, 503)
        assert state.delay == 0.04
        await throttle.record(token, 200)
        assert state.delay == pytest.approx(0.036)

    asyncio.run(scenario())


class _ConcurrencyServer:
    def __init__(self, sleep: float = 0.08) -> None:
        outer = self
        self.sleep = sleep
        self.active = 0
        self.peak = 0
        self.lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with outer.lock:
                    outer.active += 1
                    outer.peak = max(outer.peak, outer.active)
                time.sleep(outer.sleep)
                with outer.lock:
                    outer.active -= 1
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


def _make_spider(server):
    class SlowSpider(Spider):
        name = "slow-domain"

        async def start_tasks(self):
            for index in range(4):
                yield Task(payload={"index": index})

        async def start_requests(self, task, ctx):
            yield Request(
                server.base_url + f"/{task.payload['index']}",
                callback="parse",
            )

        async def parse(self, response):
            yield Item(ok=True)

    return SlowSpider


def test_async_workers_share_per_domain_concurrency_limit():
    with _ConcurrencyServer() as server:
        stats = CrawlerEngine(
            _make_spider(server),
            _fast_settings(workers=4, concurrent_requests_per_domain=1),
        ).run()

    assert stats["item_scraped"] == 4
    assert server.peak == 1


def test_per_domain_limit_zero_leaves_workers_parallel():
    with _ConcurrencyServer() as server:
        stats = CrawlerEngine(
            _make_spider(server),
            _fast_settings(workers=4, concurrent_requests_per_domain=0),
        ).run()

    assert stats["item_scraped"] == 4
    assert server.peak > 1
