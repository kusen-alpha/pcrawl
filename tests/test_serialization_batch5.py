"""Batch 5: single field maps for Request/Task plus the micro-optimization pack."""

from __future__ import annotations

import asyncio
import functools
from dataclasses import fields

from pcrawl import Request, Response, Task
from pcrawl.http import _REQUEST_FIELDS
from pcrawl.signals import SignalManager
from pcrawl.stats import Stats
from pcrawl.task import _TASK_FIELDS
from pcrawl.utils import Caller


def _tagged(marker: str, response=None) -> dict[str, object]:
    return {"marker": marker}


# -- P2-4 field maps -------------------------------------------------------


def test_request_field_map_covers_the_dataclass():
    assert set(_REQUEST_FIELDS) == {item.name for item in fields(Request)}


def test_task_field_map_covers_the_dataclass():
    assert set(_TASK_FIELDS) == {item.name for item in fields(Task)}


def test_request_round_trip_preserves_every_field():
    request = Request(
        "http://example/item?a=1",
        method="POST",
        headers={"X-Test": "1"},
        body=b"payload",
        callback="parse",
        errback=functools.partial(_tagged, "err"),
        meta={"k": "v"},
        cb_kwargs={"page": 2},
        priority=7,
        dont_filter=True,
        route="shop",
        retries=2,
        max_retries=5,
        parent_task_id="task-1",
        id="req-1",
    )

    restored = Request.from_dict(request.to_dict())

    for name in _REQUEST_FIELDS:
        if name == "errback":
            continue  # partials become wire specs on the way out
        assert getattr(restored, name) == getattr(request, name), name
    assert restored.errback["__pcrawl_partial__"]["func"].endswith("_tagged")


def test_request_copy_preserves_every_field():
    request = Request(
        "http://example/item",
        method="POST",
        headers={"X-Test": "1"},
        body=b"payload",
        callback="parse",
        meta={"k": "v"},
        cb_kwargs={"page": 2},
        priority=7,
        dont_filter=True,
        route="shop",
        retries=2,
        max_retries=5,
        parent_task_id="task-1",
        id="req-1",
    )

    copied = request.copy()

    for name in _REQUEST_FIELDS:
        assert getattr(copied, name) == getattr(request, name), name
    # Container fields are copied, not shared.
    assert copied.headers is not request.headers
    assert copied.meta is not request.meta
    assert copied.cb_kwargs is not request.cb_kwargs


def test_task_round_trip_preserves_every_field():
    task = Task(
        id="task-1",
        route="shop",
        payload={"n": 1},
        priority=3,
        retries=1,
        max_retries=4,
        created_at=123.5,
        dont_filter=True,
    )

    restored = Task.from_dict(task.to_dict())

    for name in _TASK_FIELDS:
        assert getattr(restored, name) == getattr(task, name), name


def test_follow_still_round_trips_through_the_field_map():
    request = Request("http://example/list", callback="parse", route="shop")
    response = Response(
        url=request.url, status=200, headers={}, body=b"", request=request
    )

    followed = response.follow("/next")

    assert followed.url == "http://example/next"
    assert followed.method == "GET"
    assert followed.route == "shop"
    assert followed.callback == "parse"


# -- P3-8 signals short-circuit -------------------------------------------


def test_signal_without_handlers_is_a_no_op():
    manager = SignalManager()

    async def scenario() -> None:
        await manager.send("anything", caller=Caller("async"), request=None)

    asyncio.run(scenario())


# -- P3-8 stats shards -----------------------------------------------------


def test_stats_shards_keep_counts_correct():
    stats = Stats()
    for index in range(100):
        stats.inc(f"key.{index}")
    stats.inc("key.0", 4)
    stats.set("manual", 9)
    stats.merge({"key.1": 2, "extra": 1})

    snapshot = stats.snapshot()

    assert snapshot["key.0"] == 5
    assert snapshot["key.1"] == 3
    assert snapshot["key.99"] == 1
    assert snapshot["manual"] == 9
    assert snapshot["extra"] == 1
    assert stats.get("manual") == 9
    assert stats.get("missing") == 0


def test_settings_field_names_are_cached():
    from pcrawl.settings import _field_names

    first = _field_names()
    assert first is _field_names()
    assert "workers" in first
