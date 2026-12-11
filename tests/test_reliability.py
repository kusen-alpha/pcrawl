from __future__ import annotations

import asyncio
import multiprocessing
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pcrawl import (
    REQUEST_DROPPED,
    TASK_DROPPED,
    CrawlerEngine,
    Item,
    Request,
    Response,
    Settings,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    Spider,
    Task,
)
from pcrawl.runtime import WorkerRuntime


def _fast(**extra) -> Settings:
    values = {
        "idle_timeout": 0.3,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
        "request_retry_delay": 0.01,
        "task_retry_delay": 0.01,
    }
    values.update(extra)
    return Settings(**values)


class _BaseServer:
    def __init__(self, handler_cls) -> None:
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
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


class _CookieServer(_BaseServer):
    def __init__(self) -> None:
        outer = self
        self.last_cookie: str | None = None

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                if self.path == "/set":
                    self.send_header("Set-Cookie", "sid=abc; Path=/")
                else:
                    outer.last_cookie = self.headers.get("Cookie")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return None

        super().__init__(Handler)


class _RobotsServer(_BaseServer):
    def __init__(self, disallow: str = "/blocked") -> None:
        outer = self
        self.paths: list[str] = []
        self.disallow = disallow

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.paths.append(self.path)
                if self.path == "/robots.txt":
                    body = (
                        "User-agent: *\n"
                        f"Disallow: {outer.disallow}\n"
                    ).encode()
                else:
                    body = b"ok"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return None

        super().__init__(Handler)


class _FlakyServer(_BaseServer):
    def __init__(self, status: int = 500) -> None:
        outer = self
        self.requests = 0

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests += 1
                body = b"busy"
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return None

        super().__init__(Handler)


class _SlowServer(_BaseServer):
    def __init__(self, delay: float = 0.1) -> None:
        outer = self
        self.delay = delay
        self.active = 0
        self.peak = 0
        self.lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with outer.lock:
                    outer.active += 1
                    outer.peak = max(outer.peak, outer.active)
                try:
                    time.sleep(outer.delay)
                    body = b"ok"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                finally:
                    with outer.lock:
                        outer.active -= 1

            def log_message(self, *args):
                return None

        super().__init__(Handler)


def test_session_cookie_jar_replays_cookies():
    with _CookieServer() as server:
        class CookieSpider(Spider):
            name = "cookies"
            start_urls = (server.base_url + "/set",)

            async def parse(self, response: Response):
                assert response.cookies and "sid=abc" in response.cookies[0]
                yield response.follow("/check", self.check)

            async def check(self, response: Response):
                yield Item(ok=True)

        stats = CrawlerEngine(CookieSpider, _fast()).run()

    assert stats["item_scraped"] == 1
    assert server.last_cookie == "sid=abc"


def test_robots_obey_filters_disallowed_paths():
    with _RobotsServer() as server:
        class RobotsSpider(Spider):
            name = "robots-obey"
            start_urls = (server.base_url + "/blocked", server.base_url + "/ok")

            async def parse(self, response: Response):
                yield Item(url=response.url)

        stats = CrawlerEngine(
            RobotsSpider,
            _fast(robotstxt_obey=True),
        ).run()

    assert stats["request_robotstxt_forbidden"] == 1
    assert stats["item_scraped"] == 1
    assert server.paths.count("/robots.txt") == 1
    assert "/blocked" not in server.paths


def test_robots_is_off_by_default():
    with _RobotsServer() as server:
        class RobotsSpider(Spider):
            name = "robots-off"
            start_urls = (server.base_url + "/blocked",)

            async def parse(self, response: Response):
                yield Item(url=response.url)

        stats = CrawlerEngine(RobotsSpider, _fast()).run()

    assert stats["item_scraped"] == 1
    assert "/blocked" in server.paths
    assert "/robots.txt" not in server.paths


class _RecordingExporter:
    def __init__(self) -> None:
        self.snapshots: list[dict] = []

    async def export(self, stats: dict) -> None:
        self.snapshots.append(dict(stats))


def test_queue_ready_gauge_is_sampled():
    exporter = _RecordingExporter()

    class SlowDownloader:
        def __init__(self) -> None:
            self.cookies = None

        async def fetch(self, request):
            await asyncio.sleep(0.05)
            return Response(
                url=request.url,
                status=200,
                headers={},
                body=b"<html></html>",
                request=request,
            )

        async def close(self) -> None:
            return None

    class ChainSpider(Spider):
        name = "chain"
        count = 5

        async def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        async def start_requests(self, task, ctx):
            for suffix in ("a", "b"):
                yield Request(f"http://example.test/{task.payload['index']}/{suffix}")

        async def parse(self, response):
            yield Item(url=response.url)

    stats = CrawlerEngine(
        ChainSpider,
        _fast(
            workers=2,
            stats_interval=0.02,
            stats_exporters=(exporter,),
            downloader=SlowDownloader(),
        ),
    ).run()

    assert stats["item_scraped"] == ChainSpider.count * 2
    assert "queue.request.ready" in exporter.snapshots[-1]
    assert max(snapshot.get("queue.request.ready", 0) for snapshot in exporter.snapshots) > 0


def test_stats_exporter_receives_final_snapshot():
    exporter = _RecordingExporter()

    class ExportSpider(Spider):
        name = "export"

        async def start_tasks(self):
            yield Task()

        async def start_requests(self, task, ctx):
            yield Item(ok=True)

    stats = CrawlerEngine(
        ExportSpider,
        _fast(stats_interval=0.02, stats_exporters=(exporter,)),
    ).run()

    assert stats["item_scraped"] == 1
    assert exporter.snapshots
    assert exporter.snapshots[-1]["item_scraped"] == 1


def test_per_domain_stats_are_recorded():
    with _CookieServer() as server:
        class DomainSpider(Spider):
            name = "domains"
            start_urls = (server.base_url + "/a", server.base_url + "/b")

            async def parse(self, response: Response):
                yield Item(ok=True)

        stats = CrawlerEngine(DomainSpider, _fast()).run()

    netloc = server.base_url.removeprefix("http://")
    assert stats[f"domain.{netloc}.succeeded"] == 2
    assert stats["request_succeeded"] == 2


def test_request_drop_hook_and_signal_fire():
    dropped: list[tuple[str, int | None]] = []
    events: list[str] = []
    with _FlakyServer(status=500) as server:
        class DropSpider(Spider):
            name = "request-drop-hook"
            start_urls = (server.base_url + "/",)

            async def parse(self, response: Response):
                yield Item(unexpected=True)

            async def on_request_dropped(self, request, failure, ctx):
                dropped.append(
                    (
                        request.url,
                        failure.response.status if failure.response else None,
                    )
                )

        engine = CrawlerEngine(
            DropSpider,
            _fast(request_max_retries=0, request_retry_http_codes=(500,)),
        )
        async def on_dropped(request, failure, worker_id):
            events.append(request.url)

        engine.signals.connect(REQUEST_DROPPED, on_dropped)
        stats = engine.run()

    assert stats["request_dropped"] == 1
    assert dropped == [(server.base_url + "/", 500)]
    assert events == [server.base_url + "/"]


def test_task_drop_hook_and_signal_fire():
    calls: list[str] = []
    dropped_ids: list[str] = []

    class BadTaskSpider(Spider):
        name = "task-drop-hook"

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            raise RuntimeError("boom")

        async def on_task_dropped(self, task, exc, ctx):
            calls.append(str(exc))

    engine = CrawlerEngine(BadTaskSpider, _fast(task_max_retries=0))

    async def on_dropped(task, exception, worker_id):
        dropped_ids.append(task.id)

    engine.signals.connect(TASK_DROPPED, on_dropped)
    stats = engine.run()

    assert stats["task_dropped"] == 1
    assert calls == ["boom"]
    assert len(dropped_ids) == 1


def test_sigint_stops_the_crawl_gracefully():
    with _SlowServer(delay=0.15) as server:
        class SlowSpider(Spider):
            name = "signal-stop"
            closed: str | None = None
            start_urls = tuple(server.base_url + f"/{index}" for index in range(8))

            async def parse(self, response: Response):
                yield Item(ok=True)

            async def close_spider(self, reason):
                type(self).closed = reason

        def interrupt() -> None:
            time.sleep(0.25)
            signal.raise_signal(signal.SIGINT)

        thread = threading.Thread(target=interrupt, daemon=True)
        thread.start()
        engine = CrawlerEngine(SlowSpider, _fast())
        stats = engine.run()
        thread.join(timeout=5)

    assert SlowSpider.closed == "shutdown"
    assert stats["item_scraped"] < len(SlowSpider.start_urls)
    assert engine._signal_handlers == []


class ThreadLimitSpider(Spider):
    name = "thread-global-limit"
    count = 6

    async def start_tasks(self):
        base = self.settings.get("BASE_URL")
        for index in range(self.count):
            yield Task(payload={"url": f"{base}/{index}"})

    async def start_requests(self, task, ctx):
        yield Request(task.payload["url"], callback="parse")

    async def parse(self, response):
        yield Item(ok=True)


class ProcessLimitSpider(Spider):
    name = "process-global-limit"
    count = 4

    async def start_tasks(self):
        base = self.settings.get("BASE_URL")
        for index in range(self.count):
            yield Task(payload={"url": f"{base}/{index}"})

    async def start_requests(self, task, ctx):
        yield Request(task.payload["url"], callback="parse")

    async def parse(self, response):
        yield Item(ok=True)


def test_thread_workers_share_the_global_domain_limit():
    with _SlowServer(delay=0.08) as server:
        stats = CrawlerEngine(
            ThreadLimitSpider,
            _fast(workers=3, concurrent_requests_per_domain=1, BASE_URL=server.base_url),
            mode="thread",
        ).run()

    assert stats["item_scraped"] == ThreadLimitSpider.count
    assert server.peak == 1


def test_process_workers_share_the_global_domain_limit():
    with _SlowServer(delay=0.1) as server:
        stats = CrawlerEngine(
            ProcessLimitSpider,
            _fast(
                workers=2,
                concurrent_requests_per_domain=1,
                BASE_URL=server.base_url,
                shutdown_timeout=10,
            ),
            mode="process",
        ).run()

    assert stats["item_scraped"] == ProcessLimitSpider.count


class CrashOnceSpider(Spider):
    name = "crash-once"

    async def start_tasks(self):
        yield Task(payload={"n": 1})

    async def start_requests(self, task, ctx):
        marker = self.settings.get("CRASH_MARKER")
        if marker and not os.path.exists(marker):
            with open(marker, "w", encoding="utf-8") as handle:
                handle.write("crashed")
            os._exit(1)
        yield Item(recovered=True)


def test_worker_crash_is_restarted_and_inflight_task_recovers(tmp_path):
    marker = str(tmp_path / "crash.marker")
    stats = CrawlerEngine(
        CrashOnceSpider,
        _fast(
            workers=1,
            worker_restart_limit=1,
            inflight_timeout=0.3,
            idle_timeout=1.5,
            CRASH_MARKER=marker,
        ),
        mode="process",
    ).run()

    assert os.path.exists(marker)
    assert stats["item_scraped"] == 1


class _StubQueue:
    def __init__(self, size: int = 0) -> None:
        self._size = size

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def put(self, item, **kwargs):
        return True

    async def claim(self, routes=None, timeout=0.0):
        return None

    async def ack(self, item) -> None:
        return None

    async def nack(self, item, delay=0.0) -> None:
        return None

    async def heartbeat(self, ids) -> None:
        return None

    async def size(self) -> int:
        return self._size

    async def ready_size(self) -> int:
        return self._size

    async def claimed_count(self) -> int:
        return 0


class _IdleRuntimeSpider(Spider):
    name = "idle-runtime"

    async def start_tasks(self):
        return
        yield

    async def parse(self, response):
        return
        yield


def test_idle_session_end_does_not_reopen_while_work_is_inflight():
    async def scenario() -> int:
        done = asyncio.Event()
        done.set()
        runtime = WorkerRuntime(
            spider=_IdleRuntimeSpider(),
            settings=_fast(idle_timeout=0.01),
            task_queue=_StubQueue(size=1),
            request_queue=_StubQueue(),
            worker_id="w",
            seeding_done=done,
        )
        opened = 0

        async def fake_open():
            nonlocal opened
            opened += 1
            return object()

        async def fake_run(session):
            return True

        async def fake_close(session, reason):
            return None

        runtime._open_session_with_retry = fake_open
        runtime._run_session = fake_run
        runtime._close_session = fake_close
        await asyncio.wait_for(runtime.run(), 5)
        return opened

    assert asyncio.run(scenario()) == 1


def test_keep_alive_waits_past_the_retry_budget_for_resources():
    async def scenario() -> int:
        runtime = WorkerRuntime(
            spider=_IdleRuntimeSpider(),
            settings=_fast(keep_alive=True, resource_retries=0),
            task_queue=_StubQueue(),
            request_queue=_StubQueue(),
            worker_id="w",
        )
        runtime._exhausted = (RuntimeError,)
        attempts = 0

        async def failing_open():
            nonlocal attempts
            attempts += 1
            raise RuntimeError("pool exhausted")

        runtime._open_session = failing_open

        async def stop_later() -> None:
            await asyncio.sleep(0.8)
            runtime.stop()

        watchdog = asyncio.create_task(stop_later())
        try:
            await asyncio.wait_for(runtime.run(), 5)
        finally:
            watchdog.cancel()
        return attempts

    assert asyncio.run(scenario()) >= 2


class _ReplaceTaskIdMiddleware:
    async def process_task(self, task, spider, ctx):
        return Task(payload=dict(task.payload), id="replaced")


class _SeededSpider(Spider):
    name = "seeded"

    async def start_tasks(self):
        return
        yield

    async def start_requests(self, task, ctx):
        yield Item(task_id=task.id)


def test_task_middleware_id_swap_keeps_shared_queue_bookkeeping():
    manager = multiprocessing.Manager()
    try:
        task_queue = SharedMemoryTaskQueue(
            manager.dict(), manager.Lock(), poll_interval=0.01
        )
        request_queue = SharedMemoryRequestQueue(
            manager.dict(), manager.Lock(), manager.dict(), poll_interval=0.01
        )

        async def scenario() -> None:
            await task_queue.put(Task(payload={"n": 1}, id="original"))
            done = asyncio.Event()
            done.set()
            runtime = WorkerRuntime(
                spider=_SeededSpider(),
                settings=_fast(
                    spider_middlewares=(_ReplaceTaskIdMiddleware,),
                    idle_timeout=0.05,
                ),
                task_queue=task_queue,
                request_queue=request_queue,
                worker_id="w",
                seeding_done=done,
            )
            await asyncio.wait_for(runtime.run(), 10)
            assert await task_queue.size() == 0

        asyncio.run(scenario())
    finally:
        manager.shutdown()
