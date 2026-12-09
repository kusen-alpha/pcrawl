from __future__ import annotations

import os
import tempfile

import pytest

from pcrawl import CrawlerEngine, Item, MultiProcessSpider, Settings, Task, WorkerError


def _fast_settings(**extra) -> Settings:
    values = {
        "idle_timeout": 0.15,
        "claim_poll_interval": 0.01,
        "shutdown_timeout": 10,
    }
    values.update(extra)
    return Settings(**values)


class _CrashOnOpenSpider(MultiProcessSpider):
    name = "crash-on-open"

    def start_tasks(self):
        yield Task(payload={})

    def open_session(self, session, ctx):
        raise RuntimeError("session blew up")

    def start_requests(self, task, ctx):
        yield Item(unreachable=True)


def test_process_worker_crash_surfaces_worker_error():
    with pytest.raises(WorkerError, match="exited with code"):
        CrawlerEngine(_CrashOnOpenSpider, _fast_settings(workers=1)).run()


class _CrashOnceSpider(MultiProcessSpider):
    name = "crash-once"

    def start_tasks(self):
        marker = os.path.join(
            tempfile.gettempdir(), f"pcrawl-crash-once-{os.getpid()}.flag"
        )
        try:
            os.remove(marker)
        except FileNotFoundError:
            pass
        yield Task(payload={"index": 0, "marker": marker})
        yield Task(payload={"index": 1})

    def start_requests(self, task, ctx):
        marker = task.payload.get("marker")
        if marker and not os.path.exists(marker):
            with open(marker, "w", encoding="utf-8") as handle:
                handle.write("crashed")
            os._exit(1)
        yield Item(index=task.payload["index"])


def test_process_worker_restart_recovers_after_crash():
    marker = os.path.join(
        tempfile.gettempdir(), f"pcrawl-crash-once-{os.getpid()}.flag"
    )
    try:
        stats = CrawlerEngine(
            _CrashOnceSpider,
            _fast_settings(workers=1, worker_restart_limit=1),
        ).run()
    finally:
        if os.path.exists(marker):
            os.remove(marker)

    assert stats["item_scraped"] == 1
    assert os.path.exists(marker) is False
