from __future__ import annotations

import asyncio
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar

import pytest

from pcrawl import (
    REQUEST_FAILED,
    REQUEST_RECEIVED,
    REQUEST_SUCCEEDED,
    AsyncSpider,
    CloseSpider,
    ConfigError,
    CrawlerEngine,
    Item,
    MemoryRequestQueue,
    MemoryTaskQueue,
    MultiThreadSpider,
    Request,
    RequestFailure,
    ResourceUnavailable,
    Response,
    Settings,
    Spider,
    Task,
)
from tests.helpers import (
    AsyncCallbackSpider,
    AsyncSessionSpider,
    AutoInlineSessionSpider,
    AutoProcessSessionSpider,
    AutoSessionSpider,
    AutoThreadSessionSpider,
    ProcessArgsSpider,
    ProcessCloseSpider,
    ProcessHttpSpider,
    ProcessItemSpider,
    ProcessLifecycleSpider,
    ProcessSessionSpider,
)


class _ItemSpider(Spider):
    name = "items"
    count = 5

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    def start_requests(self, task, ctx):
        yield Item(index=task.payload["index"])


class _AsyncPresetItemSpider(AsyncSpider):
    name = "async-preset-items"
    count = 4

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    def start_requests(self, task, ctx):
        yield Item(index=task.payload["index"])


class _ProcessItemSpider(_ItemSpider):
    execution_mode = "process"


def _fast_settings(**changes) -> Settings:
    values = {
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
        "task_retry_delay": 0.01,
        "request_retry_delay": 0.01,
        "request_retry_max_delay": 1.0,
    }
    values.update(changes)
    return Settings(**values)


@pytest.mark.parametrize(
    "mode,extra",
    [
        ("inline", {}),
        ("async", {"workers": 3}),
        ("thread", {"workers": 3}),
    ],
)
def test_local_modes_process_all_tasks(mode, extra):
    spider = type("S", (_ItemSpider,), {"count": 18, "execution_mode": mode})
    stats = CrawlerEngine(spider, _fast_settings(**extra)).run()
    assert stats["task_received"] == 18
    assert stats["task_succeeded"] == 18
    assert stats["item_scraped"] == 18


def test_async_callback_is_supported():
    stats = CrawlerEngine(AsyncCallbackSpider, _fast_settings()).run()
    assert stats["item_scraped"] == AsyncCallbackSpider.count


def test_async_spider_preset_applies_async_mode():
    settings = Settings(
        idle_timeout=0.15,
        claim_poll_interval=0.01,
        shutdown_timeout=10,
    )
    engine = CrawlerEngine(_AsyncPresetItemSpider, settings)
    assert engine.mode == "async"
    stats = engine.run()
    assert stats["item_scraped"] == _AsyncPresetItemSpider.count


def test_spider_lifecycle_hooks_wrap_the_run():
    events = []

    class LifecycleSpider(Spider):
        name = "lifecycle"

        async def open_spider(self):
            events.append("open")

        def start_tasks(self):
            events.append("seed")
            yield Task(payload={"n": 1})

        async def start_requests(self, task, ctx):
            events.append("task")
            yield Item(n=task.payload["n"])

        def close_spider(self, reason):
            events.append(f"close:{reason}")

    stats = CrawlerEngine(LifecycleSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert events == ["open", "seed", "task", "close:finished"]


def test_spider_close_hook_receives_error_reason():
    events = []

    class FailingSpider(Spider):
        name = "lifecycle-error"

        def open_spider(self):
            events.append("open")

        def start_tasks(self):
            events.append("seed")
            raise RuntimeError("boom")

        async def close_spider(self, reason):
            events.append(f"close:{reason}")

    with pytest.raises(RuntimeError, match="boom"):
        CrawlerEngine(FailingSpider, _fast_settings()).run()

    assert events == ["open", "seed", "close:error"]


def test_close_spider_from_callback_stops_the_run_and_reports_reason():
    class ClosingSpider(Spider):
        name = "closing"
        closed_reason: str | None = None

        def start_requests(self):
            for index in range(5):
                yield Request(
                    url=f"http://example.com/{index}",
                    callback=self.parse,
                )

        def parse(self, response):
            raise CloseSpider("enough")

        def close_spider(self, reason):
            self.closed_reason = reason

    spider = ClosingSpider()
    stats = CrawlerEngine(spider, _fast_settings()).run()

    assert spider.closed_reason == "enough"
    assert stats["request_received"] == 1
    assert stats.get("request_succeeded", 0) == 0


def test_close_spider_reason_crosses_process_workers():
    ProcessCloseSpider.closed_reason = None
    stats = CrawlerEngine(ProcessCloseSpider, _fast_settings(workers=2)).run()

    assert ProcessCloseSpider.closed_reason == "enough"
    assert stats["item_scraped"] >= 1
    assert stats["task_received"] < ProcessCloseSpider.count


def test_process_mode_runs_spider_hooks_once_in_parent():
    ProcessLifecycleSpider.events.clear()
    stats = CrawlerEngine(ProcessLifecycleSpider, _fast_settings(workers=2)).run()

    assert stats["item_scraped"] == ProcessLifecycleSpider.count
    assert ProcessLifecycleSpider.events == ["open", "close:finished"]


def test_process_mode_uses_shared_memory_queue_and_aggregates_stats():
    settings = _fast_settings(workers=2)
    stats = CrawlerEngine(ProcessItemSpider, settings).run()
    assert stats["task_received"] == ProcessItemSpider.count
    assert stats["task_succeeded"] == ProcessItemSpider.count
    assert stats["item_scraped"] == ProcessItemSpider.count


def test_spider_args_are_passed_to_inline_spider():
    class ArgsSpider(Spider):
        name = "args"
        count = 1

        def __init__(self, count=1, **kwargs):
            super().__init__(**kwargs)
            self.count = count

        def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        def start_requests(self, task, ctx):
            yield Item(index=task.payload["index"])

    stats = CrawlerEngine(
        ArgsSpider, _fast_settings(), spider_args={"count": 3}
    ).run()
    assert stats["item_scraped"] == 3


def test_spider_args_reach_thread_worker_instances():
    class ArgsSpider(MultiThreadSpider):
        name = "thread-args"
        tag = "unset"

        def start_tasks(self):
            yield Task(payload={"n": 1})

        def start_requests(self, task, ctx):
            ctx.stats.inc(f"arg.{self.tag}")
            yield Item(tag=self.tag)

    stats = CrawlerEngine(
        ArgsSpider, _fast_settings(workers=2), spider_args={"tag": "sh"}
    ).run()
    assert stats["arg.sh"] == 1


def test_spider_args_reach_process_worker_instances():
    stats = CrawlerEngine(
        ProcessArgsSpider, _fast_settings(workers=2), spider_args={"tag": "sh"}
    ).run()
    assert stats["task_succeeded"] == ProcessArgsSpider.count
    assert stats["arg.sh"] == ProcessArgsSpider.count


def test_spider_args_require_a_spider_class():
    with pytest.raises(ConfigError, match="spider_args"):
        CrawlerEngine(_ItemSpider(), _fast_settings(), spider_args={"count": 2})


def test_process_mode_uses_shared_request_queue():
    with _Server() as server:
        ProcessHttpSpider.start_urls = (server.base_url + "/",)
        try:
            stats = CrawlerEngine(ProcessHttpSpider, _fast_settings(workers=2)).run()
        finally:
            ProcessHttpSpider.start_urls = ()

    assert stats["request_received"] == 1
    assert stats["request_succeeded"] == 1
    assert stats["item_scraped"] == 1


def test_process_mode_with_local_scheduler_session_resources():
    stats = CrawlerEngine(ProcessSessionSpider, _fast_settings(workers=2)).run()
    assert stats["task_received"] == ProcessSessionSpider.count
    assert stats["item_scraped"] == ProcessSessionSpider.count


def test_embedded_purser_session_resources():
    stats = CrawlerEngine(AsyncSessionSpider, _fast_settings(workers=2)).run()
    assert stats["item_scraped"] == AsyncSessionSpider.count


def test_start_resources_receives_execution_mode_in_every_mode():
    cases = [
        (AutoInlineSessionSpider, "inline", {}),
        (AutoSessionSpider, "async", {"workers": 2}),
        (AutoThreadSessionSpider, "thread", {"workers": 2}),
        (AutoProcessSessionSpider, "process", {"workers": 2}),
    ]
    for spider_cls, expected_mode, extra in cases:
        AutoSessionSpider.seen_modes.clear()
        stats = CrawlerEngine(spider_cls, _fast_settings(**extra)).run()

        assert stats["item_scraped"] == AutoSessionSpider.count
        assert AutoSessionSpider.seen_modes == [expected_mode]


def test_purser_mode_off_forbids_a_returned_purser():
    purser = pytest.importorskip("purser")

    class ReturnsPurser(AsyncSpider):
        async def start_resources(self, *, mode):
            return purser.EmbeddedPurser()

    with pytest.raises(ConfigError, match="purser_mode='off'"):
        CrawlerEngine(ReturnsPurser, _fast_settings(purser_mode="off")).run()


def test_purser_mode_embedded_requires_an_embedded_purser():
    purser = pytest.importorskip("purser")

    class ReturnsProcessPurser(AsyncSpider):
        async def start_resources(self, *, mode):
            return purser.ProcessPurser()

    with pytest.raises(ConfigError, match="expects an EmbeddedPurser"):
        CrawlerEngine(
            ReturnsProcessPurser,
            _fast_settings(purser_mode="embedded"),
        ).run()


def test_purser_mode_local_requires_a_process_purser():
    purser = pytest.importorskip("purser")

    class ReturnsEmbeddedPurser(AsyncSpider):
        async def start_resources(self, *, mode):
            return purser.EmbeddedPurser()

    with pytest.raises(ConfigError, match="expects a ProcessPurser"):
        CrawlerEngine(
            ReturnsEmbeddedPurser,
            _fast_settings(purser_mode="local"),
        ).run()


def test_purser_mode_embedded_requires_start_resources_to_return_a_purser():
    with pytest.raises(ConfigError, match="requires start_resources"):
        CrawlerEngine(AsyncSpider, _fast_settings(purser_mode="embedded")).run()


def test_thread_mode_rejects_purser_mode_embedded():
    with pytest.raises(ConfigError, match="cannot be shared across threads"):
        CrawlerEngine(
            AutoThreadSessionSpider,
            _fast_settings(workers=2, purser_mode="embedded"),
        )


def test_legacy_resources_class_attribute_is_rejected():
    class DeclaredOnlySpider(AsyncSpider):
        resources = {"account": {"pool": "account"}}

    with pytest.raises(ConfigError, match="start_resources"):
        CrawlerEngine(DeclaredOnlySpider, _fast_settings()).run()


def test_memory_queue_route_filter_and_fifo():
    async def scenario():
        queue = MemoryTaskQueue(poll_interval=0.001)
        await queue.put(Task(route="b", priority=0, payload={"n": 1}))
        await queue.put(Task(route="a", priority=1, payload={"n": 2}))
        await queue.put(Task(route="a", priority=5, payload={"n": 3}))
        first = await queue.claim(routes={"a"}, timeout=0.01)
        second = await queue.claim(routes={"a"}, timeout=0.01)
        third = await queue.claim(timeout=0.01)
        assert first.payload["n"] == 2
        assert second.payload["n"] == 3
        assert third.route == "b"

    asyncio.run(scenario())


def test_memory_queue_priority_order_is_opt_in():
    async def scenario():
        queue = MemoryTaskQueue(poll_interval=0.001, order="priority")
        await queue.put(Task(route="b", priority=0, payload={"n": 1}))
        await queue.put(Task(route="a", priority=1, payload={"n": 2}))
        await queue.put(Task(route="a", priority=5, payload={"n": 3}))
        first = await queue.claim(routes={"a"}, timeout=0.01)
        second = await queue.claim(routes={"a"}, timeout=0.01)
        third = await queue.claim(timeout=0.01)
        assert first.payload["n"] == 3
        assert second.payload["n"] == 2
        assert third.route == "b"

    asyncio.run(scenario())


def test_memory_request_queue_dedup_and_dont_filter():
    async def scenario():
        queue = MemoryRequestQueue(poll_interval=0.001)
        first = Request("http://example.com/")
        duplicate = Request("http://example.com/")
        bypass = Request("http://example.com/", dont_filter=True)
        assert await queue.put(first) is True
        assert await queue.put(duplicate) is False
        assert await queue.put(bypass) is True
        assert await queue.size() == 2
        assert (await queue.claim(timeout=0.01)).id == first.id
        assert (await queue.claim(timeout=0.01)).id == bypass.id

    asyncio.run(scenario())


def test_memory_request_queue_priority_and_routes():
    async def scenario():
        queue = MemoryRequestQueue(poll_interval=0.001, order="priority")
        low = Request("http://example.com/low", route="a", priority=0)
        high = Request("http://example.com/high", route="a", priority=5)
        other = Request("http://example.com/other", route="b", priority=9)
        await queue.put(low)
        await queue.put(high)
        await queue.put(other)
        assert (await queue.claim(routes={"a"}, timeout=0.01)).id == high.id
        assert (await queue.claim(routes={"a"}, timeout=0.01)).id == low.id
        assert (await queue.claim(timeout=0.01)).id == other.id

    asyncio.run(scenario())


def test_request_serialization_preserves_bytes_and_callable_name():
    spider = _ItemSpider()
    request = Request(
        "http://example.com/",
        method="POST",
        body=b"\x00\xff",
        callback=spider.parse,
        parent_task_id="task-1",
    )
    restored = Request.from_dict(request.to_dict())
    assert restored.body == b"\x00\xff"
    assert restored.callback == "parse"
    assert restored.parent_task_id == "task-1"
    assert restored.id == request.id


def test_request_has_no_resource_payload():
    request = Request("http://example.com/")
    assert not hasattr(request, "resources")
    assert "resources" not in request.to_dict()


class _Server:
    def __init__(self):
        self.requests: list[dict] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests.append({"path": self.path, "headers": dict(self.headers)})
                body = b'{"next": "/follow"}' if self.path == "/" else b'{"done": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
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


class _FlakyServer:
    def __init__(self, failures: int = 1, status: int = 503):
        self.remaining = failures
        self.status = status
        self.requests = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests += 1
                if outer.remaining > 0:
                    outer.remaining -= 1
                    code = outer.status
                    body = b"busy"
                else:
                    code = 200
                    body = b'{"ok": true}'
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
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


class _HtmlServer:
    def __init__(self, html: bytes):
        self.html = html
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = outer.html if self.path == "/" else b"ok"
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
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


class _HeaderMiddleware:
    def __init__(self):
        self.requests = []
        self.responses = 0

    def process_request(self, request, spider):
        request.headers["X-Pcrawl"] = "yes"
        self.requests.append(request.url)

    def process_response(self, request, response, spider):
        self.responses += 1
        return response


class _CollectPipeline:
    def __init__(self):
        self.items = []

    def process_item(self, item, spider):
        self.items.append(dict(item))
        return item


class _ShortCircuitMiddleware:
    def process_request(self, request, spider):
        return Response(
            url=request.url,
            status=200,
            headers={},
            body=b"{}",
            request=request,
            meta=dict(request.meta),
        )


def test_http_request_callback_middleware_and_pipeline():
    middleware = _HeaderMiddleware()
    pipeline = _CollectPipeline()
    with _Server() as server:
        class HttpSpider(Spider):
            name = "http"
            start_urls = (server.base_url + "/",)
            custom_settings = Settings()

            def parse(self, response: Response):
                data = response.json()
                if "next" in data:
                    yield Item(path=data["next"])
                    yield response.follow(data["next"], self.parse)
                else:
                    yield Item(done=True)

        settings = _fast_settings(
            downloader_middlewares=(middleware,),
            item_pipelines=(pipeline,),
        )
        stats = CrawlerEngine(HttpSpider, settings).run()

    assert stats["request_received"] == 2
    assert stats["item_scraped"] == 2
    assert len(pipeline.items) == 2
    assert middleware.responses == 2
    assert len(server.requests) == 2
    assert server.requests[0]["headers"].get("X-Pcrawl") == "yes"


def test_thread_workers_get_own_spider_instances():
    class ThreadIdentitySpider(MultiThreadSpider):
        name = "thread-identity"
        count = 8
        instances: ClassVar[list[tuple[str, int]]] = []
        lock: ClassVar[threading.Lock] = threading.Lock()

        def __init__(self):
            super().__init__()
            with self.lock:
                self.instances.append((threading.current_thread().name, id(self)))

        def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        def start_requests(self, task, ctx):
            assert ctx.spider is self
            yield Item(
                index=task.payload["index"],
                worker=ctx.worker_id,
                spider=id(self),
                thread=threading.current_thread().name,
            )

    pipeline = _CollectPipeline()
    engine = CrawlerEngine(
        ThreadIdentitySpider,
        _fast_settings(workers=2, item_pipelines=(pipeline,)),
    )
    stats = engine.run()

    worker_instances = [
        (name, spider_id)
        for name, spider_id in ThreadIdentitySpider.instances
        if name != "MainThread"
    ]
    worker_ids = {spider_id for _, spider_id in worker_instances}
    worker_threads = {spider_id: name for name, spider_id in worker_instances}
    worker_to_spider = {item["worker"]: item["spider"] for item in pipeline.items}

    assert stats["item_scraped"] == ThreadIdentitySpider.count
    assert len(worker_instances) == 2
    assert len(worker_ids) == 2
    assert id(engine.spider) not in worker_ids
    assert set(worker_to_spider.values()) <= worker_ids
    assert all(
        worker_threads[item["spider"]] == item["thread"]
        for item in pipeline.items
    )


def test_thread_claim_rebinds_foreign_bound_callbacks():
    foreign_calls: list[str] = []
    worker_calls: list[int] = []

    class ForeignSpider(Spider):
        name = "foreign"

        def parse(self, response, ctx=None):
            foreign_calls.append("parse")

        def errback(self, failure, ctx=None):
            foreign_calls.append("errback")

    foreign = ForeignSpider()
    originals = [
        Request(
            url=f"http://local/{index}",
            callback=foreign.parse,
            errback=foreign.errback,
            meta={"index": index},
            parent_task_id=f"task-{index}",
        )
        for index in range(4)
    ]
    queue = MemoryRequestQueue()

    async def seed_queue():
        for request in originals:
            await queue.put(request)

    asyncio.run(seed_queue())

    class WorkerSpider(MultiThreadSpider):
        name = "thread-foreign-callback"

        def parse(self, response, ctx):
            worker_calls.append(id(self))
            assert ctx.spider is self
            yield Item(
                index=response.request.meta["index"],
                request_id=response.request.id,
                parent_task_id=response.request.parent_task_id,
                errback=response.request.errback,
                spider=id(self),
                ctx_ok=ctx.spider is self,
            )

    pipeline = _CollectPipeline()
    engine = CrawlerEngine(
        WorkerSpider,
        _fast_settings(
            workers=2,
            downloader_middlewares=(_ShortCircuitMiddleware(),),
            item_pipelines=(pipeline,),
        ),
        request_queue=queue,
    )
    stats = engine.run()

    assert stats["item_scraped"] == 4
    assert stats["request_succeeded"] == 4
    assert len(worker_calls) == 4
    assert foreign_calls == []
    assert {item["request_id"] for item in pipeline.items} == {
        request.id for request in originals
    }
    assert {item["parent_task_id"] for item in pipeline.items} == {
        f"task-{index}" for index in range(4)
    }
    assert sorted(item["index"] for item in pipeline.items) == list(range(4))
    assert all(item["errback"] == "errback" for item in pipeline.items)
    assert all(item["ctx_ok"] for item in pipeline.items)
    assert all(item["spider"] != id(engine.spider) for item in pipeline.items)
    assert all(request.callback == foreign.parse for request in originals)
    assert all(request.errback == foreign.errback for request in originals)


def test_thread_seeded_start_requests_use_worker_spider():
    seen: list[tuple[int, bool]] = []

    class SeedSpider(MultiThreadSpider):
        name = "thread-seed"
        count = 3

        def start_requests(self):
            for index in range(self.count):
                yield Request(
                    url=f"http://local/seed/{index}",
                    callback=self.parse,
                )

        def parse(self, response, ctx):
            seen.append((id(self), ctx.spider is self))
            yield Item(
                url=response.url,
                spider=id(self),
                ctx_ok=ctx.spider is self,
            )

    pipeline = _CollectPipeline()
    engine = CrawlerEngine(
        SeedSpider,
        _fast_settings(
            workers=2,
            downloader_middlewares=(_ShortCircuitMiddleware(),),
            item_pipelines=(pipeline,),
        ),
    )
    stats = engine.run()

    assert stats["item_scraped"] == SeedSpider.count
    assert len(seen) == SeedSpider.count
    assert len(pipeline.items) == SeedSpider.count
    assert all(spider_id != id(engine.spider) for spider_id, _ in seen)
    assert all(ctx_ok for _, ctx_ok in seen)


def test_thread_components_are_per_worker_for_class_declarations():
    class CountingPipeline:
        instances: ClassVar[list[int]] = []
        lock: ClassVar[threading.Lock] = threading.Lock()

        def __init__(self):
            with self.lock:
                self.instances.append(id(self))

        def process_item(self, item, spider, ctx=None):
            return item

    class ComponentSpider(MultiThreadSpider):
        name = "thread-components"
        count = 4

        def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        def start_requests(self, task, ctx):
            yield Item(index=task.payload["index"])

    settings = _fast_settings(workers=2, item_pipelines=CountingPipeline)
    stats = CrawlerEngine(ComponentSpider, settings).run()

    assert stats["item_scraped"] == ComponentSpider.count
    assert len(CountingPipeline.instances) == 2

    CountingPipeline.instances.clear()
    explicit = CountingPipeline()
    stats = CrawlerEngine(
        ComponentSpider,
        _fast_settings(workers=2, item_pipelines=(explicit,)),
    ).run()

    assert stats["item_scraped"] == ComponentSpider.count
    assert len(CountingPipeline.instances) == 1


def test_inline_lambda_callback_still_works():
    class LambdaSpider(Spider):
        name = "inline-lambda"

        def start_requests(self):
            yield Request(
                url="http://local/",
                callback=lambda response: Item(done=True),
            )

    pipeline = _CollectPipeline()
    stats = CrawlerEngine(
        LambdaSpider,
        _fast_settings(
            downloader_middlewares=(_ShortCircuitMiddleware(),),
            item_pipelines=(pipeline,),
        ),
    ).run()

    assert stats["item_scraped"] == 1


def test_start_urls_flow_through_base_task_and_request_queues():
    with _Server() as server:
        class UrlSpider(Spider):
            name = "url-spider"
            start_urls = (server.base_url + "/a", server.base_url + "/b")

            def parse(self, response: Response):
                yield Item(url=response.request.url)

        stats = CrawlerEngine(UrlSpider, _fast_settings()).run()

    assert stats["task_received"] == 2
    assert stats["task_succeeded"] == 2
    assert stats["request_received"] == 2
    assert stats["item_scraped"] == 2


def test_base_start_tasks_and_start_requests_translate_start_urls():
    class UrlSpider(Spider):
        name = "url-unit"
        start_urls = ("http://example.com/a", "http://example.com/b")

        def parse(self, response: Response):
            return None

    spider = UrlSpider()
    tasks = list(spider.start_tasks())

    assert [task.payload for task in tasks] == [
        {"url": "http://example.com/a"},
        {"url": "http://example.com/b"},
    ]

    requests = list(spider.start_requests(tasks[0]))

    assert [request.url for request in requests] == ["http://example.com/a"]
    assert requests[0].callback == spider.parse


def test_start_tasks_feed_queue_and_start_requests_receives_task():
    with _Server() as server:
        class TaskSpider(Spider):
            name = "task-requests"
            seen: list[bool] = []

            def start_tasks(self):
                yield Task(
                    payload={"from_external_source": True, "url": server.base_url + "/"},
                )

            def start_requests(self, task, ctx):
                self.seen.append(task.payload["from_external_source"])
                yield Request(url=task.payload["url"], callback=self.parse)

            def parse(self, response: Response):
                yield Item(done=True)

        stats = CrawlerEngine(TaskSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert TaskSpider.seen == [True]


def test_start_tasks_rejects_requests():
    class BadSpider(Spider):
        name = "bad-seed"

        def start_tasks(self):
            yield Request("http://example.com/")

    with pytest.raises(TypeError, match="Task objects"):
        CrawlerEngine(BadSpider, _fast_settings()).run()


def test_task_retry_then_success():
    class RetrySpider(Spider):
        name = "retry"

        def __init__(self):
            super().__init__()
            self.attempts = 0

        def start_tasks(self):
            yield Task(payload={"n": 1})

        def start_requests(self, task, ctx):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError("transient")
            yield Item(attempts=self.attempts)

    settings = _fast_settings(task_max_retries=1)
    stats = CrawlerEngine(RetrySpider, settings).run()
    assert stats["task_retried"] == 1
    assert stats["task_succeeded"] == 1
    assert stats["item_scraped"] == 1


def test_request_retry_on_http_status_then_success():
    with _FlakyServer(failures=1, status=503) as server:
        class RetryRequestSpider(Spider):
            name = "request-retry"
            start_urls = (server.base_url + "/",)
            custom_settings = Settings(
                request_max_retries=2,
                request_retry_delay=0.01,
                request_retry_http_codes=(429, 500, 502, 503, 504),
            )

            def parse(self, response: Response):
                yield Item(ok=response.json()["ok"])

        stats = CrawlerEngine(RetryRequestSpider, _fast_settings()).run()

    assert server.requests == 2
    assert stats["request_retried"] == 1
    assert stats["request_succeeded"] == 1
    assert stats["item_scraped"] == 1


def test_request_errback_receives_failure():
    with _FlakyServer(failures=10, status=500) as server:
        collected: list[dict] = []

        class ErrbackSpider(Spider):
            name = "request-errback"
            custom_settings = Settings(
                request_max_retries=0,
                request_retry_http_codes=(500,),
            )

            def start_requests(self):
                yield Request(
                    server.base_url + "/",
                    callback=self.parse,
                    errback=self.on_error,
                )

            def parse(self, response: Response):
                yield Item(unexpected=True)

            def on_error(self, failure: RequestFailure):
                collected.append(
                    {
                        "status": failure.response.status,
                        "retries": failure.retries,
                        "url": failure.request.url,
                    }
                )
                yield Item(error=failure.response.status)

        stats = CrawlerEngine(
            ErrbackSpider,
            _fast_settings(
                item_pipelines=(_CollectPipeline(),),
                request_retry_http_codes=(500,),
            ),
        ).run()

    assert collected == [{"status": 500, "retries": 0, "url": server.base_url + "/"}]
    assert stats["request_failed"] == 1
    assert stats["item_scraped"] == 1


def test_request_dropped_after_retries_exhausted():
    with _FlakyServer(failures=10, status=500) as server:
        class DroppedRequestSpider(Spider):
            name = "request-dropped"
            start_urls = (server.base_url + "/",)
            custom_settings = Settings(
                request_max_retries=1,
                request_retry_delay=0.01,
                request_retry_http_codes=(500,),
            )

            def parse(self, response: Response):
                yield Item(unexpected=True)

        stats = CrawlerEngine(DroppedRequestSpider, _fast_settings()).run()

    assert server.requests == 2
    assert stats["request_retried"] == 1
    assert stats["request_dropped"] == 1
    assert stats.get("request_failed", 0) == 0


def test_request_signals_fire_on_receive_failure_and_success():
    events: list[tuple] = []
    with _FlakyServer(failures=1, status=503) as server:
        class SignalSpider(Spider):
            name = "request-signals"
            start_urls = (server.base_url + "/",)
            custom_settings = Settings(
                request_max_retries=1,
                request_retry_delay=0.01,
                request_retry_http_codes=(503,),
            )

            def parse(self, response: Response):
                yield Item(ok=True)

        engine = CrawlerEngine(SignalSpider, _fast_settings())
        engine.signals.connect(
            REQUEST_RECEIVED,
            lambda request, worker_id: events.append(("received", request.url)),
        )
        engine.signals.connect(
            REQUEST_FAILED,
            lambda request, exception, response, worker_id: events.append(
                ("failed", response.status if response is not None else None)
            ),
        )
        engine.signals.connect(
            REQUEST_SUCCEEDED,
            lambda request, worker_id: events.append(("succeeded", request.url)),
        )
        engine.run()

    assert events == [
        ("received", server.base_url + "/"),
        ("failed", 503),
        ("received", server.base_url + "/"),
        ("succeeded", server.base_url + "/"),
    ]


def test_request_dedup_filters_duplicate_follow_links():
    html = b'<html><body><a href="/same">a</a><a href="/same">b</a></body></html>'
    with _HtmlServer(html) as server:
        class DedupSpider(Spider):
            name = "dedup"
            start_urls = (server.base_url + "/",)

            def parse(self, response: Response):
                if response.url.endswith("/"):
                    yield from response.follow_all(
                        response.css("a::attr(href)"),
                        self.parse,
                    )
                else:
                    yield Item(done=True)

        stats = CrawlerEngine(DedupSpider, _fast_settings()).run()

    assert stats["request_received"] == 2
    assert stats["request_filtered"] == 1
    assert stats["item_scraped"] == 1


def test_response_selector_urljoin_and_follow():
    request = Request("https://example.com/")
    html = (
        b"<html><head><base href='https://example.com/a/'></head><body>"
        b"<a class='next' href='b'>B</a></body></html>"
    )
    response = Response("https://example.com/", 200, {}, html, request)

    assert response.css("a.next::attr(href)").get() == "b"
    assert response.xpath("//a/@href").get() == "b"
    assert response.urljoin("b") == "https://example.com/a/b"
    followed = response.follow(response.css("a.next::attr(href)").get(), "parse")
    assert followed.url == "https://example.com/a/b"
    assert followed.callback == "parse"


def test_cb_kwargs_are_passed_to_callback():
    with _Server() as server:
        pipeline = _CollectPipeline()

        class CbSpider(Spider):
            name = "cb-kwargs"
            start_urls = (server.base_url + "/",)

            def start_requests(self):
                yield Request(
                    url=server.base_url + "/",
                    callback="parse_tag",
                    cb_kwargs={"tag": "x"},
                )

            def parse_tag(self, response: Response, tag: str):
                yield Item(tag=tag)

        stats = CrawlerEngine(
            CbSpider,
            _fast_settings(item_pipelines=(pipeline,)),
        ).run()

    assert stats["item_scraped"] == 1
    assert pipeline.items == [{"tag": "x"}]


def test_spider_can_yield_direct_item_and_follow_up_task():
    class FollowSpider(Spider):
        name = "follow"

        def start_tasks(self):
            yield Task(payload={"n": 1})

        def start_requests(self, task, ctx):
            n = task.payload["n"]
            yield Item(n=n)
            if n < 3:
                yield Task(payload={"n": n + 1})

    stats = CrawlerEngine(FollowSpider, _fast_settings()).run()
    assert stats["item_scraped"] == 3
    assert stats["task_received"] == 3


def test_log_count_stats_track_emitted_records():
    class LoggingSpider(Spider):
        name = "logging-spider"

        def open_spider(self):
            self.logger.warning("warming up")

    stats = CrawlerEngine(LoggingSpider, _fast_settings()).run()

    assert stats["log_count/WARNING"] >= 1


def test_crawled_log_uses_formatter_and_spider_field(caplog):
    caplog.set_level(logging.DEBUG)
    with _Server() as server:
        class CrawledSpider(Spider):
            name = "crawled-log"
            start_urls = (server.base_url + "/",)

            def parse(self, response):
                return None

        CrawlerEngine(CrawledSpider, _fast_settings()).run()

    records = [r for r in caplog.records if "Crawled (200)" in r.getMessage()]
    assert records
    assert records[0].spider == "crawled-log"


def test_dropped_request_logs_warning(caplog):
    caplog.set_level(logging.WARNING)
    with _FlakyServer(failures=10, status=500) as server:
        class DroppedSpider(Spider):
            name = "dropped-log"
            start_urls = (server.base_url + "/",)
            custom_settings = Settings(
                request_max_retries=0,
                request_retry_http_codes=(500,),
            )

            def parse(self, response):
                return None

        stats = CrawlerEngine(DroppedSpider, _fast_settings()).run()

    assert stats["request_dropped"] == 1
    assert any(
        "Dropped" in record.getMessage() and "HTTP 500" in record.getMessage()
        for record in caplog.records
    )


def test_close_spider_runs_before_resources_are_closed():
    order = []

    class OrderSpider(Spider):
        name = "close-order"

        def close_spider(self, reason):
            order.append("close_spider")

    engine = CrawlerEngine(OrderSpider, _fast_settings())
    original = engine._close_resources

    async def wrapped():
        order.append("close_resources")
        await original()

    engine._close_resources = wrapped
    engine.run()

    assert order == ["close_spider", "close_resources"]


def test_resource_exhaustion_with_pending_work_fails_loudly():
    purser = pytest.importorskip("purser")

    class StarvedSpider(AsyncSpider):
        name = "starved"
        count = 3

        async def start_resources(self, *, mode):
            return purser.EmbeddedPurser()

        def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        async def open_session(self, ctx):
            raise purser.PoolEmpty("no accounts available")

        def start_requests(self, task, ctx):
            yield Item(index=task.payload["index"])

    engine = CrawlerEngine(StarvedSpider, _fast_settings(resource_retries=1))
    with pytest.raises(ResourceUnavailable, match="still queued"):
        engine.run()


class _OfflineDownloader:
    def __init__(self) -> None:
        self.cookies = None

    async def fetch(self, request):
        return Response(
            url=request.url,
            status=200,
            headers={},
            body=b"<html></html>",
            request=request,
        )

    async def close(self) -> None:
        return None


class _FanoutSpider(AsyncSpider):
    name = "fanout"
    max_nodes = 60

    def start_requests(self):
        yield Request("http://example.test/0")

    async def parse(self, response, ctx):
        index = int(response.url.rsplit("/", 1)[1])
        for child in (2 * index + 1, 2 * index + 2):
            if child < self.max_nodes:
                yield Request(f"http://example.test/{child}")
        yield Item(index=index)


class _ScriptQueue:
    def __init__(self, depths, claims) -> None:
        self._depths = iter(depths)
        self._claims = iter(claims)
        self.sleeps = 0

    async def ready_size(self) -> int:
        return next(self._depths)

    async def claimed_count(self) -> int:
        return next(self._claims)


def _valve_stub(queue, *, workers=2, watermark=4):
    from types import SimpleNamespace

    from pcrawl.runtime import WorkerRuntime

    settings = SimpleNamespace(
        request_high_watermark=watermark,
        workers=workers,
        claim_poll_interval=0.001,
    )
    stub = SimpleNamespace(settings=settings, request_queue=queue)

    async def count_sleeps() -> None:
        original = asyncio.sleep

        async def counting_sleep(delay):
            queue.sleeps += 1
            await original(delay)

        asyncio.sleep = counting_sleep
        try:
            await WorkerRuntime._await_request_room(stub)
        finally:
            asyncio.sleep = original

    asyncio.run(count_sleeps())
    return queue.sleeps


def test_watermark_valve_waits_while_claims_advance():
    queue = _ScriptQueue(depths=[4, 4], claims=[0, 5, 5, 5])
    assert _valve_stub(queue) == 2


def test_watermark_valve_resumes_when_no_claim_progresses():
    queue = _ScriptQueue(depths=[4], claims=[7, 7])
    assert _valve_stub(queue) == 1


def test_watermark_valve_skips_below_watermark_and_with_one_worker():
    assert _valve_stub(_ScriptQueue(depths=[2], claims=[])) == 0
    assert _valve_stub(_ScriptQueue(depths=[9], claims=[]), workers=1) == 0


def test_request_high_watermark_keeps_fanout_crawl_live():
    stats = CrawlerEngine(
        _FanoutSpider,
        _fast_settings(
            workers=2,
            request_high_watermark=4,
            downloader=_OfflineDownloader(),
        ),
    ).run()

    assert stats["item_scraped"] == _FanoutSpider.max_nodes


def test_request_high_watermark_never_stalls_when_nothing_drains():
    class _FrozenCounterQueue(MemoryRequestQueue):
        async def claimed_count(self) -> int:
            return 0

    queue = _FrozenCounterQueue(poll_interval=0.001)
    stats = CrawlerEngine(
        _FanoutSpider,
        _fast_settings(
            workers=2,
            request_high_watermark=1,
            downloader=_OfflineDownloader(),
        ),
        request_queue=queue,
    ).run()

    assert stats["item_scraped"] == _FanoutSpider.max_nodes
