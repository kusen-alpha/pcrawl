from __future__ import annotations

import pytest

from pcrawl import (
    DownloaderMiddleware,
    ItemPipeline,
    PurserRuntime,
    Request,
    Response,
    Settings,
    SpiderMiddleware,
)
from pcrawl.protocols import DownloaderMiddleware as DownloaderMiddlewareProtocol

purser_config = pytest.importorskip("purser.config")


def test_pool_creation_defaults_to_tracked_leases():
    assert PurserRuntime._pin_lease_mode(None, None, {}) == {
        "acquire_mode": "lease"
    }
    assert PurserRuntime._pin_lease_mode({"max_slots": 2}, None, {}) == {
        "max_slots": 2,
        "acquire_mode": "lease",
    }


def test_pool_creation_respects_explicit_acquire_mode():
    explicit = {"acquire_mode": "stateless", "max_slots": 1}
    assert PurserRuntime._pin_lease_mode(explicit, None, {}) is explicit
    assert PurserRuntime._pin_lease_mode(None, None, {"acquire_mode": "stateless"}) is None
    assert PurserRuntime._pin_lease_mode(None, "one_shot", {}) == {}
    assert PurserRuntime._pin_lease_mode(
        {"profile": {"acquire_mode": "stateless"}}, None, {}
    ) == {"profile": {"acquire_mode": "stateless"}}


def test_pool_creation_leaves_poolconfig_instances_untouched():
    cfg = purser_config.PoolConfig(kind="device")
    assert PurserRuntime._pin_lease_mode(cfg, None, {}) is cfg


def test_zero_ttl_profile_still_defaults_to_lease():
    assert PurserRuntime._pin_lease_mode(None, "validated", {}) == {
        "acquire_mode": "lease"
    }


def test_response_follow_inherits_request_resources():
    request = Request("http://example.com/a", resources={"proxy": {"tags": ["cn"]}})
    response = Response(
        url="http://example.com/a",
        status=200,
        headers={},
        body=b"",
        request=request,
    )

    followed = response.follow("/b")

    assert followed.resources == {"proxy": {"tags": ["cn"]}}
    assert followed.meta == request.meta


def test_settings_extra_keys_are_case_insensitive():
    settings = Settings(MY_FLAG=1, AcRoNyM="x")

    assert settings["my_flag"] == 1
    assert settings.get("MY_FLAG") == 1
    assert "My_Flag" in settings
    assert settings["acronym"] == "x"


def test_component_protocols_are_runtime_checkable():
    class Pipeline:
        def process_item(self, item, spider, ctx):
            return item

    class Middleware:
        def process_request(self, request, spider, ctx):
            return None

        def process_response(self, request, response, spider, ctx):
            return response

    class SpiderMiddlewareImpl:
        def process_task(self, task, spider, ctx):
            return task

        def process_item(self, item, spider, ctx):
            return item

    request = Request("http://example.com/a")
    assert isinstance(Pipeline(), ItemPipeline)
    assert isinstance(Middleware(), DownloaderMiddleware)
    assert isinstance(Middleware(), DownloaderMiddlewareProtocol)
    assert isinstance(SpiderMiddlewareImpl(), SpiderMiddleware)
    assert not isinstance(request, ItemPipeline)
