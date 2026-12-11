from __future__ import annotations

import os
import time

import pytest

from pcrawl import CrawlerEngine, Item, Settings, Spider, Task, WorkerError


def _fast_settings(**extra) -> Settings:
    values = {
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
    }
    values.update(extra)
    return Settings(**values)


class _CrashOnOpenSpider(Spider):
    name = "crash-on-open"

    async def start_tasks(self):
        yield Task(payload={})

    async def open_session(self, ctx):
        raise RuntimeError("session blew up")

    async def start_requests(self, task, ctx):
        yield Item(unreachable=True)


def test_process_worker_crash_surfaces_worker_error():
    with pytest.raises(WorkerError, match="exited with code"):
        CrawlerEngine(
            _CrashOnOpenSpider, _fast_settings(workers=1), mode="process"
        ).run()


class _CrashOnceSpider(Spider):
    name = "crash-once"

    async def start_tasks(self):
        yield Task(payload={"index": 0})
        yield Task(payload={"index": 1})

    async def start_requests(self, task, ctx):
        marker = self.settings.get("CRASH_MARKER")
        if task.payload["index"] == 0 and marker and not os.path.exists(marker):
            with open(marker, "w", encoding="utf-8") as handle:
                handle.write("crashed")
            os._exit(1)
        yield Item(index=task.payload["index"])


def test_process_worker_restart_recovers_after_crash(tmp_path):
    marker = tmp_path / "crash.marker"
    started = time.monotonic()
    stats = CrawlerEngine(
        _CrashOnceSpider,
        _fast_settings(
            workers=1,
            worker_restart_limit=1,
            inflight_timeout=600,
            CRASH_MARKER=str(marker),
        ),
        mode="process",
    ).run()
    elapsed = time.monotonic() - started

    assert marker.exists()
    # The crashed claim is retried, so both tasks complete exactly once.
    assert stats["item_scraped"] == 2
    # A known-dead worker's claim is requeued immediately, not after
    # INFLIGHT_TIMEOUT (set to 600s here).
    assert elapsed < 60
