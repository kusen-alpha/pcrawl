from __future__ import annotations

import asyncio
import functools
import inspect
import threading

import pytest

from pcrawl import (
    ConfigError,
    CrawlerEngine,
    Item,
    Request,
    Response,
    Settings,
    SignalManager,
    Spider,
    SpiderContext,
    Stats,
    SyncSpider,
    SyncSpiderContext,
    SyntaxMismatch,
    Task,
)
from pcrawl.signals import ITEM_SCRAPED
from pcrawl.utils import Caller, callable_syntax
from tests.helpers import SyncItemSpider, SyncSessionSpider


def _fast(workers: int = 1, **extra) -> Settings:
    values: dict = {
        "workers": workers,
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
        "task_retry_delay": 0.01,
        "request_retry_delay": 0.01,
        "request_retry_max_delay": 1.0,
    }
    values.update(extra)
    return Settings(**values)


def _context(cls, session=None):
    return cls(
        spider=object(),
        settings=Settings(),
        session=session,
        purser=None,
        stats=Stats(),
        signals=SignalManager(),
        worker_id="worker",
        runtime=None,
        downloader=None,
    )


class _Session:
    def __init__(self):
        self.user: dict = {}
        self.invalidations: list = []

    def invalidate(self, outcome=None):
        self.invalidations.append(outcome)


def test_facades_publish_their_syntax():
    assert Spider.syntax == "async"
    assert SyncSpider.syntax == "sync"


def test_twin_contexts_share_fields_but_not_invalidate_syntax():
    assert tuple(SpiderContext.__dataclass_fields__) == tuple(
        SyncSpiderContext.__dataclass_fields__
    )
    assert inspect.iscoroutinefunction(SpiderContext.invalidate)
    assert not inspect.iscoroutinefunction(SyncSpiderContext.invalidate)

    sync_session = _Session()
    _context(SyncSpiderContext, sync_session).invalidate("banned")
    assert sync_session.invalidations == ["banned"]

    async_session = _Session()
    asyncio.run(_context(SpiderContext, async_session).invalidate("quota"))
    assert async_session.invalidations == ["quota"]


def test_invalidate_without_a_session_is_a_config_error():
    with pytest.raises(ConfigError, match="ctx.invalidate"):
        _context(SyncSpiderContext).invalidate()


def test_sync_caller_rejects_an_awaitable_result():
    async def produce():
        return 1

    def hook():
        return produce()

    with pytest.raises(ConfigError, match="awaitable"):
        asyncio.run(Caller("sync").call(hook))


def test_sync_caller_can_offload_hooks_to_a_worker_thread():
    seen: list[str] = []

    def hook():
        seen.append(threading.current_thread().name)

    asyncio.run(Caller("sync", offload_sync=True).call(hook))
    assert seen and seen[0] != "MainThread"


def test_async_caller_rejects_a_sync_callable():
    def hook():
        return 7

    with pytest.raises(SyntaxMismatch, match="async def"):
        asyncio.run(Caller("async").call(hook))


def test_sync_caller_rejects_an_async_callable():
    async def hook():
        return 7

    with pytest.raises(SyntaxMismatch, match="write it with def"):
        asyncio.run(Caller("sync").call(hook))


def test_callable_syntax_classifies_objects_and_partials():
    class AsyncCallable:
        async def __call__(self):
            return None

    class SyncCallable:
        def __call__(self):
            return None

    assert callable_syntax(AsyncCallable()) == "async"
    assert callable_syntax(SyncCallable()) == "sync"
    assert callable_syntax(functools.partial(AsyncCallable())) == "async"
    assert callable_syntax(object()) is None


def test_spider_hooks_without_ctx_receive_no_ctx_argument():
    class NoCtxSpider(SyncSpider):
        name = "no-ctx"

        def start_tasks(self):
            yield 1

    seen: list[object] = []

    def start_requests(task):
        seen.append(task)
        return []

    async def run():
        return [item async for item in Caller("sync").results(start_requests, 1)]

    assert asyncio.run(run()) == []
    assert seen == [1]


def test_spider_hooks_with_ctx_receive_it_where_declared():
    received: list[tuple] = []

    async def hook(positional, ctx=None):
        received.append((positional, ctx))
        return None

    asyncio.run(Caller("async").call(hook, "first", ctx="CTX"))
    assert received == [("first", "CTX")]

    received.clear()

    async def keyword_hook(value, *, context):
        received.append((value, context))

    asyncio.run(
        Caller("async").call(keyword_hook, "second", ctx="CTX2")
    )
    assert received == [("second", "CTX2")]


@pytest.mark.parametrize(
    "mode,workers",
    [
        ("inline", 1),
        ("inline", 3),
        ("thread", 2),
        ("process", 2),
    ],
)
def test_sync_syntax_runs_in_every_topology(mode, workers):
    stats = CrawlerEngine(SyncItemSpider, _fast(workers), mode=mode).run()

    assert stats["task_received"] == SyncItemSpider.count
    assert stats["task_succeeded"] == SyncItemSpider.count
    assert stats["item_scraped"] == SyncItemSpider.count


@pytest.mark.parametrize("mode", ["inline", "thread", "process"])
def test_sync_session_resources_follow_the_matrix(mode):
    stats = CrawlerEngine(SyncSessionSpider, _fast(2), mode=mode).run()

    assert stats["item_scraped"] == SyncSessionSpider.count


def test_inline_sync_hooks_run_off_the_event_loop():
    served: list[str] = []

    class ProbeSpider(SyncSpider):
        name = "probe"

        def start_tasks(self):
            yield Task(payload={})

        def start_requests(self, task, ctx):
            served.append(threading.current_thread().name)
            yield Item(done=True)

    CrawlerEngine(ProbeSpider, _fast()).run()

    assert served and served[0] != "MainThread"


class _AsyncShortCircuit:
    async def process_request(self, request, spider):
        return Response(
            request.url, 200, {}, b"", request, meta=dict(request.meta)
        )


class _SyncShortCircuit:
    def process_request(self, request, spider):
        return Response(
            request.url, 200, {}, b"", request, meta=dict(request.meta)
        )


def _async_callback_spider(callback):
    class CallbackSpider(Spider):
        name = "callback-mismatch"

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            yield Request("http://local/", callback=callback)

    return CallbackSpider


def _sync_callback_spider(callback):
    class CallbackSpider(SyncSpider):
        name = "sync-callback-mismatch"

        def start_tasks(self):
            yield Task(payload={})

        def start_requests(self, task, ctx):
            yield Request("http://local/", callback=callback)

    return CallbackSpider


def test_async_spider_rejects_a_sync_callback():
    def sync_callback(response):
        yield Item(ok=True)

    spider = _async_callback_spider(sync_callback)
    settings = _fast(downloader_middlewares=(_AsyncShortCircuit(),))

    with pytest.raises(SyntaxMismatch, match="async def"):
        CrawlerEngine(spider, settings).run()


def test_sync_spider_rejects_an_async_callback():
    async def async_callback(response):
        yield Item(ok=True)

    spider = _sync_callback_spider(async_callback)
    settings = _fast(downloader_middlewares=(_SyncShortCircuit(),))

    with pytest.raises(SyntaxMismatch, match="write it with def"):
        CrawlerEngine(spider, settings).run()


def test_async_spider_rejects_sync_middleware_and_pipeline():
    class SyncMiddleware:
        def process_request(self, request, spider):
            return None

    class SyncPipeline:
        def process_item(self, item, spider):
            return item

    class AsyncSpider(Spider):
        name = "component-mismatch"

        async def start_tasks(self):
            yield Task(payload={})

    with pytest.raises(SyntaxMismatch, match="async def"):
        CrawlerEngine(
            AsyncSpider, _fast(downloader_middlewares=(SyncMiddleware(),))
        ).run()
    with pytest.raises(SyntaxMismatch, match="async def"):
        CrawlerEngine(AsyncSpider, _fast(item_pipelines=(SyncPipeline(),))).run()


def test_sync_spider_rejects_async_pipeline():
    class AsyncPipeline:
        async def process_item(self, item, spider):
            return item

    class BlockingSpider(SyncSpider):
        name = "sync-component-mismatch"

        def start_tasks(self):
            yield Task(payload={})

    with pytest.raises(SyntaxMismatch, match="write it with def"):
        CrawlerEngine(
            BlockingSpider, _fast(item_pipelines=(AsyncPipeline(),))
        ).run()


def test_async_spider_rejects_a_sync_stats_exporter():
    class SyncExporter:
        def export(self, stats):
            return None

    class AsyncSpider(Spider):
        name = "exporter-mismatch"

        async def start_tasks(self):
            yield Task(payload={})

    with pytest.raises(SyntaxMismatch, match="async def"):
        CrawlerEngine(AsyncSpider, _fast(stats_exporters=(SyncExporter,))).run()


def test_async_spider_rejects_a_sync_signal_handler():
    seen: list[Item] = []

    class AsyncSpider(Spider):
        name = "signal-mismatch"

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            yield Item(ok=True)

    engine = CrawlerEngine(AsyncSpider, _fast())
    engine.signals.connect(ITEM_SCRAPED, lambda item, worker_id: seen.append(item))

    with pytest.raises(SyntaxMismatch, match="async def"):
        engine.run()
    assert seen == []


def test_subclass_cannot_override_syntax():
    with pytest.raises(TypeError, match="must not set syntax"):

        class BadSpider(Spider):
            syntax = "sync"


def test_inherited_hook_mismatch_is_rejected():
    class SyncMixin:
        def parse(self, response):
            return None

    with pytest.raises(TypeError, match="async def"):

        class BrokenSpider(SyncMixin, Spider):
            name = "inherited-mismatch"
