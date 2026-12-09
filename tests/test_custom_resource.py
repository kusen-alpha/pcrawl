from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Annotated

import pytest

from pcrawl import (
    AsyncSpider,
    CrawlerEngine,
    Item,
    Request,
    ResourceOutcome,
    Response,
    Settings,
    Task,
)

purser_resources = pytest.importorskip("purser.core.resource")
purser_adapters = pytest.importorskip("purser.adapters.base")

Resource = purser_resources.Resource
PayloadField = purser_resources.PayloadField
AcquireRequest = purser_resources.AcquireRequest
ResourceAdapter = purser_adapters.ResourceAdapter


@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None
    region: Annotated[str | None, PayloadField()] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


class CustomResourceSpider(AsyncSpider):
    name = "custom-resource"
    count = 3

    async def start_resources(self, purser_runtime):
        purser_runtime.register_adapter(DeviceAdapter())
        device = purser_runtime.create_pool("device", "device", config={"max_slots": 1})
        await device.upsert(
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

    def start_tasks(self):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def open_session(self, session):
        device = await session.acquire("device", {"use_limit": 10})
        assert type(device.resource).__name__ == "DeviceResource"
        session.user["device_id"] = device.resource_id
        session.user["device_serial"] = device.payload["serial"]

    def start_requests(self, task, ctx):
        ctx.get_lease("device").mark_used()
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
    settings = Settings(
        idle_timeout=0.15,
        claim_poll_interval=0.01,
        shutdown_timeout=10,
        resource_wait_timeout=8,
        **extra,
    )
    stats = CrawlerEngine(spider_cls, settings).run()

    assert stats["task_received"] == CustomResourceSpider.count
    assert stats["item_scraped"] == CustomResourceSpider.count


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


def _fast_settings(**extra) -> Settings:
    return Settings(
        idle_timeout=0.15,
        claim_poll_interval=0.01,
        shutdown_timeout=10,
        resource_wait_timeout=8,
        **extra,
    )


def test_request_lease_stays_live_through_callback_and_meta_is_json_safe():
    handles = []

    with _JsonServer() as server:

        class RequestLeaseSpider(AsyncSpider):
            name = "request-lease"

            async def start_resources(self, purser_runtime):
                purser_runtime.register_adapter(DeviceAdapter())
                device = purser_runtime.create_pool(
                    "device", "device", config={"max_slots": 1}
                )
                await device.upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )

            def start_requests(self):
                yield Request(
                    server.base_url + "/",
                    resources={"device": AcquireRequest(use_limit=5)},
                )

            async def parse(self, response: Response, ctx):
                lease = ctx.get_lease("device")
                assert lease.released is False
                assert type(lease.resource).__name__ == "DeviceResource"

                snapshot = response.meta["pcrawl_resources"]["device"]
                assert set(snapshot) == {"resource_id", "payload", "tags"}
                assert snapshot["resource_id"] == lease.resource_id
                json.dumps(snapshot)
                json.dumps(response.follow("/next").to_dict())

                lease.mark_used()
                lease.set_outcome(ResourceOutcome.BANNED)
                handles.append(lease)
                yield Item(device=lease.resource_id, used=lease.used)

        stats = CrawlerEngine(RequestLeaseSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert stats["request_succeeded"] == 1
    assert len(handles) == 1
    assert handles[0].released is True
    assert handles[0].used == 1
    assert handles[0].outcome is ResourceOutcome.BANNED


class _PoolAccessSpider(AsyncSpider):
    name = "pool-access"

    async def start_resources(self, purser_runtime):
        purser_runtime.register_adapter(DeviceAdapter())
        device = purser_runtime.create_pool("device", "device", config={"max_slots": 1})
        await device.upsert(
            [
                {"id": "device-1", "serial": "serial-1"},
                {"id": "device-2", "serial": "serial-2"},
            ],
            import_validate="on_import",
        )

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, session, ctx):
        assert ctx.worker_id
        session.user["device"] = (await session.acquire("device")).resource_id

    async def start_requests(self, task, ctx):
        pool = ctx.get_pool("device")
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
            device=ctx.session.user["device"],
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
def test_ctx_get_pool_supports_stats_and_reads_in_every_mode(spider_cls, extra):
    stats = CrawlerEngine(spider_cls, _fast_settings(**extra)).run()

    assert stats["item_scraped"] == 1
    assert stats["task_received"] == 1


class _RenewLimitSpider(AsyncSpider):
    name = "renew-limit"

    async def start_resources(self, purser_runtime):
        purser_runtime.register_adapter(DeviceAdapter())
        device = purser_runtime.create_pool(
            "device", "device", config={"max_slots": 1}
        )
        await device.upsert(
            [{"id": "device-1", "serial": "serial-1"}],
            import_validate="on_import",
        )

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, session, ctx):
        await session.acquire("device", {"use_limit": 0})

    async def start_requests(self, task, ctx):
        # purser raises LeaseLimitReached; the pcrawl backend maps it to False.
        assert await ctx.get_pool("device").renew() is False
        yield Item(ok=True)


def test_embedded_renew_rejection_maps_to_false():
    stats = CrawlerEngine(_RenewLimitSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1


class _ManagedPoolSpider(AsyncSpider):
    name = "managed-pool"

    async def start_resources(self, purser_runtime):
        purser_runtime.register_adapter(DeviceAdapter())
        device = purser_runtime.create_pool("device", "device", config={"max_slots": 1})
        await device.upsert(
            [
                {"id": "device-1", "serial": "serial-1"},
                {"id": "device-2", "serial": "serial-2"},
            ],
            import_validate="on_import",
        )

    def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, session, ctx):
        pool = ctx.get_pool("device")
        lease = await pool.acquire()
        assert lease is ctx.get_lease("device")
        assert session.leases["device"] is lease
        session.user["device_id"] = lease.resource_id

    async def start_requests(self, task, ctx):
        pool = ctx.get_pool("device")
        stats = await pool.stats()
        assert stats["total"] == 2
        assert await pool.renew() is True

        held = ctx.get_lease("device")
        async with pool.lease() as nested:
            assert nested is held
        assert held.released is False

        assert await pool.release() is True
        assert "device" not in ctx.session
        lease = await pool.acquire()
        assert ctx.get_lease("device") is lease
        yield Item(total=stats["total"], device=lease.resource_id)


class InlineManagedPoolSpider(_ManagedPoolSpider):
    execution_mode = "inline"


class ThreadManagedPoolSpider(_ManagedPoolSpider):
    execution_mode = "thread"


class ProcessManagedPoolSpider(_ManagedPoolSpider):
    execution_mode = "process"


@pytest.mark.parametrize(
    "spider_cls,extra",
    [
        (InlineManagedPoolSpider, {}),
        (_ManagedPoolSpider, {"workers": 2}),
        (ThreadManagedPoolSpider, {"workers": 2}),
        (ProcessManagedPoolSpider, {"workers": 2}),
    ],
)
def test_managed_pool_registers_session_lease_in_every_mode(spider_cls, extra):
    stats = CrawlerEngine(spider_cls, _fast_settings(**extra)).run()

    assert stats["item_scraped"] == 1
    assert stats["task_received"] == 1


def test_managed_pool_allows_manual_request_lease_release():
    released = []

    with _JsonServer() as server:

        class ManualRequestLeaseSpider(AsyncSpider):
            name = "manual-request-lease"

            async def start_resources(self, purser_runtime):
                purser_runtime.register_adapter(DeviceAdapter())
                device = purser_runtime.create_pool(
                    "device", "device", config={"max_slots": 1}
                )
                await device.upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )

            def start_requests(self):
                yield Request(
                    server.base_url + "/",
                    resources={"device": AcquireRequest(use_limit=5)},
                )

            async def parse(self, response, ctx):
                pool = ctx.get_pool("device")
                lease = await pool.acquire()
                assert lease is ctx.get_lease("device")
                assert "device" in ctx.request_leases

                assert await pool.release(outcome=ResourceOutcome.BANNED) is True
                assert lease.released is True
                assert "device" not in ctx.request_leases
                with pytest.raises(KeyError):
                    ctx.get_lease("device")
                assert await pool.release() is True

                released.append(lease)
                yield Item(device=lease.resource_id)

        stats = CrawlerEngine(ManualRequestLeaseSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert len(released) == 1
    assert released[0].released is True
    assert released[0].outcome is ResourceOutcome.BANNED


def test_resource_hooks_receive_ctx():
    seen: dict[str, str] = {}

    with _JsonServer() as server:

        class HookCtxSpider(AsyncSpider):
            name = "hook-ctx"

            async def start_resources(self, purser_runtime):
                purser_runtime.register_adapter(DeviceAdapter())
                device = purser_runtime.create_pool(
                    "device", "device", config={"max_slots": 1}
                )
                await device.upsert(
                    [{"id": "device-1", "serial": "serial-1"}],
                    import_validate="on_import",
                )

            def open_session(self, session, ctx):
                seen["open"] = ctx.worker_id

            def session_routes(self, session, ctx):
                seen["routes"] = ctx.worker_id
                return None

            def bind_resource(self, request, name, handle, ctx):
                seen["bind"] = ctx.worker_id
                request.meta.setdefault("pcrawl_resources", {})[name] = {
                    "resource_id": handle.resource_id,
                }

            def close_session(self, session, reason, ctx):
                seen["close"] = ctx.worker_id

            def start_requests(self):
                yield Request(
                    server.base_url + "/",
                    resources={"device": AcquireRequest(use_limit=2)},
                )

            def parse(self, response, ctx):
                lease = ctx.get_lease("device")
                assert lease.released is False
                yield Item(device=lease.resource_id)

        stats = CrawlerEngine(HookCtxSpider, _fast_settings()).run()

    assert stats["item_scraped"] == 1
    assert set(seen) == {"open", "routes", "bind", "close"}
    assert len(set(seen.values())) == 1
