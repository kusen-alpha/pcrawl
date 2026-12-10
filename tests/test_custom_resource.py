from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Annotated, ClassVar

import pytest

from pcrawl import (
    AsyncSpider,
    CrawlerEngine,
    Item,
    MultiThreadSpider,
    Request,
    ResourceUnavailable,
    Response,
    Settings,
    Task,
)

purser = pytest.importorskip("purser")
purser_resources = pytest.importorskip("purser.core.resource")
purser_adapters = pytest.importorskip("purser.adapters.base")

Resource = purser_resources.Resource
PayloadField = purser_resources.PayloadField
AcquireRequest = purser.AcquireRequest
UsageOutcome = purser.UsageOutcome
ResourceAdapter = purser_adapters.ResourceAdapter


@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None
    region: Annotated[str | None, PayloadField()] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


def _purser_for(mode: str):
    if mode in ("inline", "async"):
        return purser.EmbeddedPurser()
    return purser.ProcessPurser()


def _fast_settings(**extra) -> Settings:
    values = {
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
    }
    values.update(extra)
    return Settings(**values)


class CustomResourceSpider(AsyncSpider):
    name = "custom-resource"
    count = 3

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.register_adapter(DeviceAdapter())
        ps.create_pool(
            "device",
            "device",
            acquire_mode="lease",
            max_slots=1,
            wait_timeout=5,
        )
        await ps.pool("device").upsert(
            [
                DeviceResource(
                    id="device-1",
                    kind="device",
                    serial="serial-1",
                    region="cn",
                ),
                {"id": "device-2", "serial": "serial-2", "region": "us"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("device").acquire(
            AcquireRequest(timeout=5)
        )
        assert type(lease.resource).__name__ == "DeviceResource"
        ctx.session.leases["device"] = lease
        ctx.session.user["device_id"] = lease.rid
        ctx.session.user["device_serial"] = lease.payload["serial"]

    def start_requests(self, task, ctx):
        yield Item(
            index=task.payload["index"],
            device=ctx.user["device_id"],
            serial=ctx.user["device_serial"],
        )


class InlineCustomResourceSpider(CustomResourceSpider):
    execution_mode = "inline"


class ThreadCustomResourceSpider(CustomResourceSpider):
    execution_mode = "thread"


class ProcessCustomResourceSpider(CustomResourceSpider):
    execution_mode = "process"


@pytest.mark.parametrize(
    "spider_cls,extra",
    [
        (InlineCustomResourceSpider, {}),
        (CustomResourceSpider, {"workers": 2}),
        (ThreadCustomResourceSpider, {"workers": 2}),
        (ProcessCustomResourceSpider, {"workers": 2}),
    ],
)
def test_start_resources_supports_custom_resource(spider_cls, extra):
    stats = CrawlerEngine(spider_cls, _fast_settings(**extra)).run()

    assert stats["task_received"] == CustomResourceSpider.count
    assert stats["item_scraped"] == CustomResourceSpider.count


class _PoolAccessSpider(AsyncSpider):
    name = "pool-access"

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.register_adapter(DeviceAdapter())
        ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
        await ps.pool("device").upsert(
            [
                {"id": "device-1", "serial": "serial-1"},
                {"id": "device-2", "serial": "serial-2"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, ctx):
        assert ctx.worker_id
        lease = await ctx.purser.pool("device").acquire(
            AcquireRequest(timeout=5)
        )
        ctx.session.leases["device"] = lease
        ctx.session.user["device"] = lease.rid

    async def start_requests(self, task, ctx):
        pool = ctx.purser.pool("device")
        assert ctx.purser.get_pool("device") is pool
        stats = await pool.stats()
        leases = await pool.leases()
        counts = await pool.counts(by_name=True)
        assert stats["total"] == 2
        assert len(leases) == 1
        assert sum(counts.values()) == 2
        yield Item(
            total=stats["total"],
            leases=len(leases),
            counts=sum(counts.values()),
            device=ctx.user["device"],
        )


class InlinePoolAccessSpider(_PoolAccessSpider):
    execution_mode = "inline"


class ThreadPoolAccessSpider(_PoolAccessSpider):
    execution_mode = "thread"


class ProcessPoolAccessSpider(_PoolAccessSpider):
    execution_mode = "process"


@pytest.mark.parametrize(
    "spider_cls,extra",
    [
        (InlinePoolAccessSpider, {}),
        (_PoolAccessSpider, {"workers": 2}),
        (ThreadPoolAccessSpider, {}),
        (ProcessPoolAccessSpider, {}),
    ],
)
def test_ctx_purser_pool_supports_native_reads_in_every_mode(spider_cls, extra):
    stats = CrawlerEngine(spider_cls, _fast_settings(**extra)).run()

    assert stats["item_scraped"] == 1
    assert stats["task_received"] == 1


class _SessionHooksSpider(AsyncSpider):
    name = "session-hooks"
    seen: ClassVar[dict[str, str]] = {}

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.register_adapter(DeviceAdapter())
        ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
        await ps.pool("device").upsert(
            [{"id": "device-1", "serial": "serial-1"}],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, ctx):
        type(self).seen["open"] = ctx.worker_id
        lease = await ctx.purser.pool("device").acquire(
            AcquireRequest(timeout=5)
        )
        ctx.session.leases["device"] = lease

    def session_routes(self, ctx):
        type(self).seen["routes"] = ctx.worker_id
        return None

    def start_requests(self, task, ctx):
        assert ctx.session.id
        assert "device" in ctx.session.leases
        yield Item(device=ctx.session.leases["device"].rid)

    def close_session(self, ctx, reason):
        type(self).seen["close"] = ctx.worker_id


def test_session_hooks_receive_ctx_in_every_position():
    _SessionHooksSpider.seen = {}
    stats = CrawlerEngine(_SessionHooksSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert set(_SessionHooksSpider.seen) == {"open", "routes", "close"}
    assert len(set(_SessionHooksSpider.seen.values())) == 1


class _BanSpider(AsyncSpider):
    name = "ban-device"
    count = 2
    devices: ClassVar[list[str]] = []

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.register_adapter(DeviceAdapter())
        ps.create_pool(
            "device",
            "device",
            acquire_mode="lease",
            max_slots=1,
            wait_timeout=5,
        )
        await ps.pool("device").upsert(
            [
                {"id": "device-1", "serial": "serial-1"},
                {"id": "device-2", "serial": "serial-2"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("device").acquire(
            AcquireRequest(timeout=5)
        )
        type(self).devices.append(lease.rid)
        ctx.session.leases["device"] = lease

    async def start_requests(self, task, ctx):
        if task.payload["index"] == 0:
            await ctx.session.leases["device"].ban(reason="banned in test")
            await ctx.invalidate(UsageOutcome.BANNED)
        yield Item(index=task.payload["index"], device=ctx.session.user.get("device"))


def test_banning_a_device_invalidates_the_session_and_swaps_it():
    _BanSpider.devices = []
    stats = CrawlerEngine(_BanSpider, _fast_settings()).run()

    assert stats["task_received"] == _BanSpider.count
    assert stats["item_scraped"] == _BanSpider.count
    assert len(_BanSpider.devices) == 2
    assert _BanSpider.devices[0] != _BanSpider.devices[1]


class _ExhaustedSpider(AsyncSpider):
    name = "exhausted"

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.create_pool("account", "account", acquire_mode="lease", max_slots=1)
        return ps

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, ctx):
        await ctx.purser.pool("account").acquire(
            AcquireRequest(timeout=0.2)
        )

    def start_requests(self, task, ctx):
        yield Item(unexpected=True)


def test_empty_pool_retries_then_raises_with_work_left():
    with pytest.raises(ResourceUnavailable, match="still queued"):
        CrawlerEngine(
            _ExhaustedSpider,
            _fast_settings(resource_retries=1),
        ).run()


class _OneSlotSpider(AsyncSpider):
    name = "one-slot"
    count = 4

    async def start_resources(self, *, mode):
        ps = _purser_for(mode)
        ps.create_pool("account", "account", acquire_mode="lease", max_slots=1)
        await ps.pool("account").upsert(
            [{"id": "account-1"}],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("account").acquire(
            AcquireRequest(timeout=0.2)
        )
        ctx.session.leases["account"] = lease

    def start_requests(self, task, ctx):
        yield Item(index=task.payload["index"])


def test_starved_workers_exit_without_failing_the_crawl():
    stats = CrawlerEngine(
        _OneSlotSpider,
        _fast_settings(workers=3, resource_retries=1),
    ).run()

    assert stats["item_scraped"] == _OneSlotSpider.count


class _JsonServer:
    def __init__(self) -> None:
        outer = self
        self.requests = 0

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests += 1
                body = b'{"ok": true}'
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


def test_session_lease_stays_live_through_callbacks_and_meta_is_json_safe():
    leases = []

    with _JsonServer() as server:

        class SessionLeaseSpider(AsyncSpider):
            name = "session-lease"

            async def start_resources(self, *, mode):
                ps = purser.EmbeddedPurser()
                ps.register_adapter(DeviceAdapter())
                ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
                await ps.pool("device").upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )
                return ps

            def start_requests(self):
                yield Request(server.base_url + "/")

            async def parse(self, response: Response, ctx):
                lease = ctx.session.leases["device"]
                assert type(lease.resource).__name__ == "DeviceResource"
                json.dumps(response.meta)
                json.dumps(response.follow("/next").to_dict())
                await lease.renew(used=1)
                leases.append(lease)
                yield Item(device=lease.rid, used=lease.used)

            async def open_session(self, ctx):
                lease = await ctx.purser.pool("device").acquire(
                    AcquireRequest(use_limit=5, timeout=5)
                )
                ctx.session.leases["device"] = lease

        stats = CrawlerEngine(SessionLeaseSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert stats["request_succeeded"] == 1
    assert len(leases) == 1
    assert leases[0].used == 1
    assert leases[0].outcome is UsageOutcome.OK


def test_sync_process_purser_parent_serves_sync_worker_handles():
    class SyncHandleSpider(MultiThreadSpider):
        name = "sync-handle"
        count = 2

        def start_resources(self, *, mode):
            ps = purser.SyncProcessPurser()
            ps.register_adapter(DeviceAdapter())
            ps.create_pool(
                "device",
                "device",
                acquire_mode="lease",
                max_slots=1,
                wait_timeout=5,
            )
            ps.pool("device").upsert(
                [{"id": "device-1", "serial": "serial-1", "region": "cn"}],
                import_validate="on_import",
            )
            return ps

        def start_tasks(self):
            for index in range(self.count):
                yield Task(payload={"index": index})

        async def open_session(self, ctx):
            ctx.session.leases["device"] = ctx.purser.pool("device").acquire(
                AcquireRequest(use_limit=5, timeout=5)
            )

        async def start_requests(self, task, ctx):
            lease = ctx.session.leases["device"]
            assert type(lease.resource).__name__ == "DeviceResource"
            yield Item(index=task.payload["index"])

    stats = CrawlerEngine(SyncHandleSpider, _fast_settings(workers=1)).run()

    assert stats["item_scraped"] == SyncHandleSpider.count


def test_lease_lost_requeues_without_consuming_retry_budget():
    seen = []
    requests = []

    with _JsonServer() as server:

        class LeaseLostSpider(AsyncSpider):
            name = "lease-lost"

            async def start_resources(self, *, mode):
                ps = _purser_for(mode)
                ps.register_adapter(DeviceAdapter())
                ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
                await ps.pool("device").upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )
                return ps

            async def open_session(self, ctx):
                ctx.session.leases["device"] = await ctx.purser.pool(
                    "device"
                ).acquire(AcquireRequest(use_limit=10, timeout=5))

            def start_requests(self):
                request = Request(server.base_url + "/")
                requests.append(request)
                yield request

            async def parse(self, response, ctx):
                seen.append(response.status)
                if len(seen) == 1:
                    raise purser.LeaseLost("lease revoked")
                yield Item(ok=True)

        stats = CrawlerEngine(LeaseLostSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert stats.get("request_retried", 0) == 0
    assert seen == [200, 200]
    assert requests[0].retries == 0


def test_lease_limit_recycles_session_with_quota_outcome():
    seen = []
    reasons = []
    requests = []

    with _JsonServer() as server:

        class LeaseLimitSpider(AsyncSpider):
            name = "lease-limit"

            async def start_resources(self, *, mode):
                ps = purser.EmbeddedPurser()
                ps.register_adapter(DeviceAdapter())
                ps.create_pool(
                    "device",
                    "device",
                    acquire_mode="lease",
                    max_slots=1,
                    usage_quota=10,
                )
                await ps.pool("device").upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )
                return ps

            async def open_session(self, ctx):
                ctx.session.leases["device"] = await ctx.purser.pool(
                    "device"
                ).acquire(AcquireRequest(use_limit=1, timeout=5))

            def close_session(self, ctx, reason):
                reasons.append(reason)

            def start_requests(self):
                request = Request(server.base_url + "/")
                requests.append(request)
                yield request

            async def parse(self, response, ctx):
                seen.append(response.status)
                if len(seen) == 1:
                    await ctx.session.leases["device"].mark_used()
                    await ctx.session.leases["device"].mark_used()
                yield Item(ok=True)

        stats = CrawlerEngine(LeaseLimitSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert stats.get("request_retried", 0) == 0
    assert seen == [200, 200]
    assert requests[0].retries == 0
    assert reasons[0] == "quota_exhausted:LeaseLimitReached"
