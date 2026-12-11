from __future__ import annotations

import pytest

from pcrawl import (
    CloseSpider,
    Item,
    Request,
    Response,
    Spider,
    SyncSpider,
    Task,
)


def _purser_for(mode: str, syntax: str = "async"):
    pytest.importorskip("purser")
    import purser

    if mode == "inline":
        return purser.Purser() if syntax == "async" else purser.SyncPurser()
    if mode == "thread":
        return purser.ThreadPurser() if syntax == "async" else purser.SyncThreadPurser()
    return (
        purser.ProcessPurser() if syntax == "async" else purser.SyncProcessPurser()
    )


class ItemSpider(Spider):
    name = "process-items"
    count = 12

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        yield Item(index=task.payload["index"], worker=ctx.worker_id)


class ArgsSpider(Spider):
    name = "process-args"
    count = 4
    tag = "unset"

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        ctx.stats.inc(f"arg.{self.tag}")
        yield Item(index=task.payload["index"], tag=self.tag)


class LifecycleSpider(Spider):
    name = "process-lifecycle"
    count = 4
    events: list[str] = []

    async def open_spider(self):
        type(self).events.append("open")

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        yield Item(index=task.payload["index"])

    async def close_spider(self, reason):
        type(self).events.append(f"close:{reason}")


class CloseSpiderHelper(Spider):
    name = "process-close"
    count = 6
    closed_reason: str | None = None

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        yield Item(index=task.payload["index"])
        raise CloseSpider("enough")

    async def close_spider(self, reason):
        type(self).closed_reason = reason


class CallbackSpider(Spider):
    name = "callback"
    count = 6

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        index = task.payload["index"]
        yield Request(url=f"http://local/{index}", callback="parse_item")

    async def parse_item(self, response: Response):
        yield Item(url=response.url, source=response.meta.get("source", "seed"))


class HttpSpider(Spider):
    name = "process-http"
    start_urls: tuple[str, ...] = ()
    count = 2

    async def parse(self, response: Response):
        yield Item(done=True)


class AsyncCallbackSpider(Spider):
    name = "async-callback"
    count = 3

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        await _yield_one()
        yield Item(index=task.payload["index"])


async def _yield_one():
    return None


class SessionSpider(Spider):
    name = "session"
    count = 5

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        pool = await ps.create_pool(
            "account", "account", acquire_mode="lease", max_slots=1
        )
        await pool.upsert(
            [
                {"id": "a1", "username": "u1"},
                {"id": "a2", "username": "u2"},
            ],
            import_validate="on_import",
        )
        return ps

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("account")
        lease = await pool.acquire()
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def start_requests(self, task, ctx=None):
        yield Item(
            index=task.payload["index"],
            account=ctx.user["account"]["username"],
        )

    async def close_session(self, ctx, reason):
        ctx.session.user.clear()


class AutoSessionSpider(SessionSpider):
    name = "auto-session"
    seen_modes: list[str] = []

    async def start_resources(self, *, mode):
        type(self).seen_modes.append(mode)
        return await super().start_resources(mode=mode)


class SyncSessionSpider(SyncSpider):
    name = "sync-session"
    count = 5

    def start_resources(self, *, mode):
        ps = _purser_for(mode, "sync")
        ps.create_pool("account", "account", acquire_mode="lease", max_slots=1)
        ps.pool("account").upsert(
            [
                {"id": "a1", "username": "u1"},
                {"id": "a2", "username": "u2"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    def open_session(self, ctx):
        lease = ctx.purser.pool("account").acquire()
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    def start_requests(self, task, ctx=None):
        yield Item(
            index=task.payload["index"],
            account=ctx.user["account"]["username"],
        )

    def close_session(self, ctx, reason):
        ctx.session.user.clear()


class SyncItemSpider(SyncSpider):
    name = "sync-items"
    count = 6

    def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    def start_requests(self, task, ctx=None):
        yield Item(index=task.payload["index"], worker=ctx.worker_id)
