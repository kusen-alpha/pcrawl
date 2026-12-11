from __future__ import annotations

import asyncio
import logging
import multiprocessing
import os
import signal
import sys
import time
from collections.abc import Callable, Mapping
from contextlib import suppress
from queue import Empty
from typing import Any, cast

from .exceptions import ConfigError, WorkerError
from .log import configure_logging
from .purser_support import PurserHandoff, close_worker_purser
from .queue import (
    RequestQueue,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    TaskQueue,
    request_queue_from_config,
    shared_request_queue_config,
    shared_task_queue_config,
    task_queue_from_config,
    worker_owner,
)
from .runtime import RuntimeConfig
from .settings import Settings
from .signals import QueueSignalProxy, SignalManager
from .spider import SpiderClass
from .stats import Stats
from .throttle import process_throttle_config, process_throttle_from_config
from .utils import Caller, cancel_task, load_object, object_path

logger = logging.getLogger("pcrawl.supervisor")

_TERMINATE_GRACE = 5.0


class Supervisor:
    """Drives the process-mode workers for ``CrawlerEngine``.

    Owns spawning, crash restarts, owner-based in-flight recovery and the
    grace-then-terminate shutdown. The engine keeps queue construction and the
    stop/seeding events; this class only consumes them.
    """

    def __init__(
        self,
        *,
        settings: Settings,
        spider_cls: SpiderClass,
        spider_args: Mapping[str, Any],
        task_queue: TaskQueue,
        request_queue: RequestQueue,
        stop_event: Any,
        seeding_done: Any,
        handoff: PurserHandoff | None,
        signals: SignalManager,
        stats: Stats,
        caller: Caller,
        ensure_manager: Callable[[], Any],
    ) -> None:
        self.settings = settings
        self.spider_cls = spider_cls
        self.spider_args = spider_args
        self.task_queue = task_queue
        self.request_queue = request_queue
        self.stop_event = stop_event
        self.seeding_done = seeding_done
        self.handoff = handoff
        self.signals = signals
        self.stats = stats
        self.caller = caller
        self.ensure_manager = ensure_manager

    async def run(self) -> str | None:
        ctx = cast(
            "multiprocessing.context.DefaultContext",
            multiprocessing.get_context(self.settings.mp_start_method),
        )
        stop_event = self.stop_event
        if isinstance(self.task_queue, SharedMemoryTaskQueue):
            tq_config = shared_task_queue_config(self.task_queue)
        else:
            raise ConfigError(
                "process mode requires a shared-memory task queue; "
                "pass task_queue=None to let the engine choose"
            )
        if isinstance(self.request_queue, SharedMemoryRequestQueue):
            rq_config = shared_request_queue_config(self.request_queue)
        else:
            raise ConfigError(
                "process mode requires a shared-memory request queue; "
                "pass request_queue=None to let the engine choose"
            )
        throttle_config = process_throttle_config(self.ensure_manager())
        stats_queue = ctx.Queue()
        close_reason_queue = ctx.Queue()
        signals_queue = ctx.Queue()

        worker_config = {
            "settings": self.settings.to_dict(),
            "spider_path": object_path(self.spider_cls),
            "spider_args": dict(self.spider_args),
            "task_queue": tq_config,
            "request_queue": rq_config,
            "purser": (
                None if self.handoff is None else self.handoff.to_config()
            ),
            "stop_event": stop_event,
            "seeding_done": self.seeding_done,
            "throttle": throttle_config,
            "stats_queue": stats_queue,
            "close_reason_queue": close_reason_queue,
            "signals_queue": signals_queue,
        }

        def spawn(index: int) -> Any:
            process = ctx.Process(
                target=run_process_worker,
                args=(worker_config, index),
                name=f"pcrawl-worker-{index}",
            )
            process.start()
            return process

        slots: list[Any | None] = []
        restarts = [0] * self.settings.workers
        crashed: list[tuple[int, int | None]] = []
        for index in range(self.settings.workers):
            slots.append(spawn(index))

        try:
            while True:
                alive = False
                for index, process in enumerate(list(slots)):
                    if process is None:
                        continue
                    if process.is_alive():
                        alive = True
                        continue
                    process.join(timeout=0)
                    code = process.exitcode
                    slots[index] = None
                    if stop_event.is_set():
                        continue
                    if code not in (0, None):
                        if restarts[index] < self.settings.worker_restart_limit:
                            restarts[index] += 1
                            await self._recover_crashed_worker(index, process)
                            slots[index] = spawn(index)
                            alive = True
                            logger.warning(
                                "worker %s exited with code %s; restarting (%s/%s)",
                                index,
                                code,
                                restarts[index],
                                self.settings.worker_restart_limit,
                            )
                        else:
                            crashed.append((index, code))
                            stop_event.set()
                            break
                self._drain_stats(stats_queue)
                await self._drain_signals(signals_queue)
                if stop_event.is_set() or not alive:
                    break
                await asyncio.sleep(0.05)
        except KeyboardInterrupt:
            stop_event.set()
        finally:
            if sys.exc_info()[0] is not None:
                # A supervisor-side failure still lets workers converge instead
                # of sitting out the full shutdown timeout.
                stop_event.set()
            deadline = time.monotonic() + self.settings.shutdown_timeout
            for process in slots:
                if process is None:
                    continue
                remaining = max(0.0, deadline - time.monotonic())
                process.join(timeout=remaining)
            grace_deadline = time.monotonic() + _TERMINATE_GRACE
            for process in slots:
                if process is None or not process.is_alive():
                    continue
                remaining = max(0.0, grace_deadline - time.monotonic())
                process.join(timeout=remaining)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5)
            self._drain_stats(stats_queue)
            stats_queue.close()
            await self._drain_signals(signals_queue)
            signals_queue.close()
            close_reason = self._drain_close_reason(close_reason_queue)
            close_reason_queue.close()
        if crashed:
            index, code = crashed[0]
            raise WorkerError(
                f"worker process {index} exited with code {code}; "
                "enable worker_restart_limit to retry crashed workers"
            )
        return close_reason

    async def _recover_crashed_worker(self, index: int, process: Any) -> None:
        # The worker is known dead, so return its claims now instead of
        # waiting for INFLIGHT_TIMEOUT to expire them.
        if process.pid is None:
            return
        owner = worker_owner(index, process.pid)
        for queue in (self.task_queue, self.request_queue):
            if not isinstance(
                queue, (SharedMemoryTaskQueue, SharedMemoryRequestQueue)
            ):
                continue
            try:
                await queue.requeue_owner(owner)
            except Exception:
                logger.exception(
                    "failed to recover in-flight work from worker %s", index
                )

    def _drain_stats(self, stats_queue: Any) -> None:
        while True:
            try:
                worker_stats = stats_queue.get_nowait()
            except Empty:
                return
            except (EOFError, OSError):
                return
            if isinstance(worker_stats, Mapping):
                self.stats.merge(dict(worker_stats))

    async def _drain_signals(self, signals_queue: Any) -> None:
        while True:
            try:
                event = signals_queue.get_nowait()
            except Empty:
                return
            except (EOFError, OSError):
                return
            if not isinstance(event, tuple) or len(event) != 2:
                continue
            signal, payload = event
            if not isinstance(signal, str) or not isinstance(payload, Mapping):
                continue
            await self.signals.send(signal, caller=self.caller, **dict(payload))

    @staticmethod
    def _drain_close_reason(reason_queue: Any) -> str | None:
        reason = None
        while True:
            try:
                value = reason_queue.get_nowait()
            except Empty:
                return reason
            except (EOFError, OSError):
                return reason
            if reason is None:
                reason = str(value)


class _StatsDeltaSender:
    def __init__(self, stats: Stats, queue: Any) -> None:
        self.stats = stats
        self.queue = queue
        self._last: dict[str, int | float] = {}

    async def run(self, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            self.flush()

    def flush(self) -> None:
        current = self.stats.snapshot()
        delta = {
            key: value - self._last.get(key, 0)
            for key, value in current.items()
            if value - self._last.get(key, 0)
        }
        if delta:
            self.queue.put(delta)
        self._last = dict(current)


def run_process_worker(config: dict[str, Any], index: int) -> None:
    """Entry point for a long-lived child process (must stay importable)."""

    with suppress(ValueError, OSError):
        # The parent owns shutdown; a Ctrl-C in the terminal must not tear
        # down children before their claims are recovered.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    settings = Settings.from_dict(config["settings"])
    configure_logging(settings)
    spider_cls = load_object(config["spider_path"])
    spider = spider_cls(**(config.get("spider_args") or {}))
    spider.settings = settings
    task_queue = task_queue_from_config(config["task_queue"])
    request_queue = request_queue_from_config(config["request_queue"])
    owner = worker_owner(index)
    if isinstance(task_queue, SharedMemoryTaskQueue):
        task_queue.bind_owner(owner)
    if isinstance(request_queue, SharedMemoryRequestQueue):
        request_queue.bind_owner(owner)

    handoff = None
    if config.get("purser"):
        handoff = PurserHandoff.from_config(config["purser"])
    throttle = None
    if config.get("throttle"):
        throttle = process_throttle_from_config(config["throttle"], settings)
    stats = Stats()
    stats_queue = config.get("stats_queue")
    close_reason_queue = config.get("close_reason_queue")
    signals_queue = config.get("signals_queue")
    reporter = _StatsDeltaSender(stats, stats_queue) if stats_queue is not None else None
    signals = QueueSignalProxy(signals_queue) if signals_queue is not None else None

    async def main() -> None:
        await task_queue.open()
        await request_queue.open()
        runtime = None
        report_task = None
        if reporter is not None:
            report_task = asyncio.create_task(
                reporter.run(float(settings.process_stats_interval))
            )
        try:
            runtime = RuntimeConfig(
                settings=settings,
                task_queue=task_queue,
                request_queue=request_queue,
                handoff=handoff,
                signals=signals,
                stats=stats,
                external_stop=config["stop_event"],
                seeding_done=config.get("seeding_done"),
                throttle=throttle,
                normalize_callbacks=True,
            ).build(spider, f"{settings.name}-proc-{os.getpid()}-{index}")
            await runtime.run()
        finally:
            await cancel_task(report_task)
            await request_queue.close()
            await task_queue.close()
            if handoff is not None:
                try:
                    await close_worker_purser(sync=handoff.sync)
                except Exception:
                    logger.exception("failed to close purser worker handles")
            if reporter is not None:
                reporter.flush()
            if (
                close_reason_queue is not None
                and runtime is not None
                and runtime.close_reason is not None
            ):
                close_reason_queue.put(runtime.close_reason)

    try:
        asyncio.run(main())
    except Exception:
        logger.exception("pcrawl worker process failed")
        raise
