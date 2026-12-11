from __future__ import annotations

import asyncio
import functools

import pytest

from pcrawl import ConfigError, Request, Response, Settings
from pcrawl.downloader import HttpDownloader
from pcrawl.utils import resolve_callable


def _tagged(marker: str, response=None) -> dict[str, object]:
    return {"marker": marker}


class _CallableObject:
    def __call__(self, response) -> None:  # pragma: no cover - never invoked
        return None


def test_partial_callback_survives_serialization():
    request = Request("http://example/", callback=functools.partial(_tagged, "hello"))

    data = request.to_dict()
    spec = data["callback"]["__pcrawl_partial__"]
    assert spec["func"].endswith("_tagged")

    restored = Request.from_dict(data)
    callback = resolve_callable(object(), restored.callback)
    assert callback() == {"marker": "hello"}


def test_partial_of_bound_method_rebinds_to_claiming_spider():
    class StubSpider:
        name = "stub"

        def parse(self, marker):
            return marker

    first, second = StubSpider(), StubSpider()
    request = Request("http://example/", callback=functools.partial(first.parse, "x"))

    spec = request.to_dict()["callback"]["__pcrawl_partial__"]
    assert spec["func"] == "parse"

    callback = resolve_callable(second, request.to_dict()["callback"])
    assert callback.func.__self__ is second
    assert callback() == "x"


def test_partial_of_local_function_is_rejected_at_enqueue():
    def local(marker):
        return marker

    request = Request("http://example/", callback=functools.partial(local, "x"))
    with pytest.raises(ConfigError, match="local function"):
        request.to_dict()


def test_lambda_callback_is_rejected_at_enqueue():
    request = Request("http://example/", callback=lambda response: None)
    with pytest.raises(ConfigError, match="local function"):
        request.to_dict()


def test_callable_object_callback_is_rejected_at_enqueue():
    request = Request("http://example/", callback=_CallableObject())
    with pytest.raises(ConfigError, match="strings, module-level functions"):
        request.to_dict()


def test_partial_with_unpicklable_arguments_is_rejected_at_enqueue():
    request = Request(
        "http://example/",
        callback=functools.partial(_tagged, lambda value: value),
    )
    with pytest.raises(ConfigError, match="picklable"):
        request.to_dict()


def test_follow_copies_request_fields_and_resets_identity():
    errback = functools.partial(_tagged, "err")
    request = Request(
        "http://example/list/?a=1",
        method="POST",
        headers={"Referer": "http://example/"},
        body=b"payload",
        callback="parse",
        errback=errback,
        meta={"k": "v"},
        cb_kwargs={"page": 2},
        priority=7,
        dont_filter=True,
        route="shop",
        retries=2,
        max_retries=5,
        parent_task_id="task-1",
    )
    response = Response(url=request.url, status=200, headers={}, body=b"", request=request)

    followed = response.follow("/next")

    assert followed.url == "http://example/next"
    assert followed.method == "GET"
    assert followed.headers == {"Referer": "http://example/"}
    assert followed.body == b"payload"
    assert followed.callback == "parse"
    assert followed.errback is errback
    assert followed.meta == {"k": "v"}
    assert followed.cb_kwargs == {"page": 2}
    assert followed.priority == 7
    assert followed.dont_filter is True
    assert followed.route == "shop"
    assert followed.max_retries == 5
    assert followed.parent_task_id == "task-1"
    assert followed.retries == 0
    assert followed.id != request.id


def test_follow_kwargs_override_inherited_fields():
    request = Request("http://example/", callback="parse", route="a", priority=9)
    response = Response(url=request.url, status=200, headers={}, body=b"", request=request)

    followed = response.follow(
        "/next", callback="other", route="b", priority=1, dont_filter=True
    )

    assert followed.callback == "other"
    assert followed.route == "b"
    assert followed.priority == 1
    assert followed.dont_filter is True


def test_downloader_evicts_least_recent_client():
    class FakeClient:
        def __init__(self) -> None:
            self.closed = False

        async def aclose(self) -> None:
            self.closed = True

    async def scenario() -> None:
        downloader = HttpDownloader(Settings())
        fakes = {}
        for index in range(HttpDownloader._MAX_CLIENTS):
            key = f"p{index}"
            fakes[key] = FakeClient()
            downloader._clients[key] = fakes[key]

        try:
            fresh = "http://pnew.invalid:8080"
            await downloader._client_for(Request("http://example/", meta={"proxy": fresh}))
            assert len(downloader._clients) == HttpDownloader._MAX_CLIENTS
            assert fakes["p0"].closed is True
            assert fresh in downloader._clients

            touched = downloader._clients.pop("p1")
            downloader._clients["p1"] = touched
            await downloader._client_for(Request("http://example/", meta={"proxy": "p1"}))
            assert not touched.closed
            assert len(downloader._clients) == HttpDownloader._MAX_CLIENTS
        finally:
            await downloader.close()

    asyncio.run(scenario())
