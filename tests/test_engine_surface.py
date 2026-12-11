"""Batch 6: pin CrawlerEngine's public surface and the unified runtime builder."""

from __future__ import annotations

import inspect

from pcrawl import Settings, Spider
from pcrawl.engine import CrawlerEngine
from pcrawl.queue import MemoryRequestQueue, MemoryTaskQueue
from pcrawl.runtime import RuntimeConfig, WorkerRuntime


class _SurfaceSpider(Spider):
    name = "surface"


_EXPECTED_INIT = [
    "self",
    "spider",
    "settings",
    "mode",
    "settings_module",
    "spider_args",
    "task_queue",
    "request_queue",
    "signals",
    "stats",
]


def test_engine_constructor_signature_is_stable():
    signature = inspect.signature(CrawlerEngine.__init__)

    assert list(signature.parameters) == _EXPECTED_INIT
    assert signature.parameters["mode"].default == "inline"
    assert list(inspect.signature(CrawlerEngine.run).parameters) == ["self"]
    assert list(inspect.signature(CrawlerEngine.run_async).parameters) == ["self"]


def test_engine_public_attributes_survive_the_split():
    engine = CrawlerEngine(_SurfaceSpider)

    assert engine.mode == "inline"
    assert engine.syntax == "async"
    assert engine.spider_cls is _SurfaceSpider
    assert engine.caller.offload_sync is True
    assert engine.task_queue is None
    assert engine.request_queue is None


def test_runtime_config_is_the_single_worker_builder():
    settings = Settings()
    spider = _SurfaceSpider()
    config = RuntimeConfig(
        settings=settings,
        task_queue=MemoryTaskQueue(),
        request_queue=MemoryRequestQueue(),
        offload_sync=True,
    )

    runtime = config.build(spider, "worker-1")

    assert isinstance(runtime, WorkerRuntime)
    assert runtime.worker_id == "worker-1"
    assert runtime.caller.offload_sync is True
    assert runtime.normalize_callbacks is False
    assert runtime.spider is spider
    assert spider.settings is settings


def test_process_shaped_config_flips_the_policy_flags():
    config = RuntimeConfig(
        settings=Settings(),
        task_queue=MemoryTaskQueue(),
        request_queue=MemoryRequestQueue(),
        normalize_callbacks=True,
    )

    runtime = config.build(_SurfaceSpider(), "worker-2")

    assert runtime.caller.offload_sync is False
    assert runtime.normalize_callbacks is True


def test_process_entrypoint_stays_importable_from_engine():
    from pcrawl.engine import run_process_worker as via_engine
    from pcrawl.supervisor import run_process_worker as via_supervisor

    assert via_engine is via_supervisor
