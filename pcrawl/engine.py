from __future__ import annotations

import asyncio
import logging
import multiprocessing
import os
import shutil
import signal
import tempfile
import threading
import time
from collections.abc import Mapping
from contextlib import suppress
from queue import Empty
from types import ModuleType
from typing import Any, cast

from .exceptions import CloseSpider, ConfigError, ResourceUnavailable, WorkerError
from .http import Request
from .item import Item
from .log import LogCounterHandler, configure_logging, log_stats
from .purser_support import (
    PurserHandoff,
    close_worker_purser,
    handoff_from,
    validate_purser,
)
from .queue import (
    MemoryTaskQueue,
    RequestQueue,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    TaskQueue,
    make_request_queue,
    request_queue_from_config,
    shared_request_queue_config,
    shared_task_queue_config,
    task_queue_from_config,
    worker_owner,
)
from .runtime import WorkerRuntime
from .settings import Settings
from .signals import SPIDER_CLOSED, SPIDER_OPENED, SignalManager
from .spider import ExecutionMode, Spider, SpiderContext
from .stats import Stats
from .task import Task
from .throttle import (
    InLoopThrottle,
    ThreadThrottleProxy,
    process_throttle_config,
    process_throttle_from_config,
)
from .utils import (
    accepts_no_required_args,
    build_components,
    call_maybe_ctx,
    iter_results,
    load_object,
    maybe_await,
    object_path,
)

logger = logging.getLogger("pcrawl.engine")


class CrawlerEngine:
    """Owns execution mode, resource backend, queue and worker lifecycle."""

    def __init__(
        self,
        spider: type[Spider] | Spider,
        settings: Settings | Mapping[str, Any] | None = None,
        *,
        settings_module: str | ModuleType | None = None,
        spider_args: Mapping[str, Any] | None = None,
        task_queue: TaskQueue | None = None,
        request_queue: RequestQueue | None = None,
        signals: SignalManager | None = None,
        stats: Stats | None = None,
    ) -> None:
        if spider_args and not isinstance(spider, type):
            raise ConfigError(
                "spider_args require a Spider class; a Spider instance is "
                "already constructed"
            )
        self.spider_args = dict(spider_args or {})
        self.spider_cls: type[Spider] = spider if isinstance(spider, type) else type(spider)
        self.spider = spider(**self.spider_args) if isinstance(spider, type) else spider
        self.settings = self._resolve_settings(settings, settings_module)
        self.mode = self._resolve_execution_mode()
        self.settings.validate()
        self._validate_seed_mix()
        if self.mode in ("thread", "process") and self.settings.purser_mode == "embedded":
            raise ConfigError(
                "embedded purser cannot be shared across threads/processes; "
                "use purser_mode='local' or leave it on 'auto'"
            )
        self.spider.settings = self.settings
        self.task_queue = task_queue
        self.request_queue = request_queue
        self.signals = signals or SignalManager()
        self.stats = stats or Stats()
        self.purser: Any = None
        self._manager: Any = None
        self._task_queue: TaskQueue | None = None
        self._request_queue: RequestQueue | None = None
        self._purser_handoff: PurserHandoff | None = None
        self._run_stop: Any = None
        self._seeding_done: Any = None
        self._feed_root: str | None = None
        self._throttle: InLoopThrottle | None = None
        self._exporters: list[Any] = []
        self._signal_handlers: list[tuple[int, Any]] = []
        self._signal_seen: int | None = None

    def _resolve_settings(
        self,
        settings: Settings | Mapping[str, Any] | None,
        settings_module: str | ModuleType | None,
    ) -> Settings:
        resolved = Settings.load(settings_module=settings_module)
        if getattr(self.spider_cls, "settings", None) is not None:
            raise ConfigError(
                "Spider.settings is no longer supported; use Spider.custom_settings instead"
            )
        self._apply_settings(
            resolved,
            getattr(self.spider_cls, "custom_settings", None),
            "Spider.custom_settings",
        )
        self._apply_settings(resolved, settings, "engine settings")
        return resolved

    def _resolve_execution_mode(self) -> ExecutionMode:
        mode = getattr(self.spider_cls, "execution_mode", None)
        if mode not in ("inline", "async", "thread", "process"):
            raise ConfigError(
                f"{self.spider_cls.__name__}.execution_mode must be one of "
                "'inline', 'async', 'thread' or 'process'; got {mode!r}"
            )
        return cast("ExecutionMode", mode)

    def _validate_seed_mix(self) -> None:
        start_requests = self.spider.start_requests
        if getattr(start_requests, "__func__", None) is Spider.start_requests:
            return
        if not accepts_no_required_args(start_requests):
            return
        base_tasks = (
            getattr(self.spider.start_tasks, "__func__", None) is Spider.start_tasks
        )
        if not base_tasks:
            raise ConfigError(
                "start_requests() without a task cannot consume Tasks produced "
                "by a custom start_tasks(); implement start_requests(task, ctx) "
                "or drop the custom start_tasks"
            )

    def _uses_seeded_requests(self) -> bool:
        """Whether a zero-argument ``start_requests`` override supplies the seed.

        In that style the override is the task source: ``start_urls`` and the
        base ``start_tasks`` are not consumed, matching Scrapy's convention.
        """

        start_requests = self.spider.start_requests
        if getattr(start_requests, "__func__", None) is Spider.start_requests:
            return False
        return accepts_no_required_args(start_requests)


    @staticmethod
    def _apply_settings(
        target: Settings,
        source: Settings | Mapping[str, Any] | None,
        label: str,
    ) -> None:
        if source is None:
            return
        if isinstance(source, Settings):
            target.update(source.explicit_values())
            return
        if isinstance(source, Mapping):
            target.update(source)
            return
        raise ConfigError(f"{label} must be a Settings object or a mapping")

    def run(self) -> dict[str, Any]:
        return asyncio.run(self.run_async())

    async def run_async(self) -> dict[str, Any]:
        handler = None
        if self.settings.getbool("LOG_ENABLED"):
            handler = LogCounterHandler(self.stats)
            logging.getLogger().addHandler(handler)
        stats_task: asyncio.Task[None] | None = None
        seed_task: asyncio.Task[None] | None = None
        self._run_stop = self._make_event()
        self._seeding_done = self._make_event()
        self._signal_seen = None
        self._install_signal_handlers()
        self._exporters = self._build_exporters()
        try:
            try:
                await self._start_resources()
            except BaseException:
                await self._close_resources()
                raise

            spider_opened = False
            close_reason = "finished"
            feed_ready = False
            try:
                await self._call_open_spider()
                spider_opened = True
                await self.signals.send(SPIDER_OPENED, spider=self.spider)

                self._prepare_feed()
                feed_ready = True
                self._task_queue = self._build_task_queue()
                self._request_queue = self._build_request_queue()
                await self._task_queue.open()
                await self._request_queue.open()
                await self._seed_start_requests(self._request_queue)
                seed_task = asyncio.create_task(
                    self._stream_tasks(
                        self._task_queue,
                        self._seeding_done,
                        self._run_stop,
                    )
                )
                stats_task = self._start_stats_task()

                if self.mode == "process":
                    run_reason = await self._run_process(
                        self._task_queue,
                        self._request_queue,
                    )
                else:
                    run_reason = await self._run_in_process(
                        self._task_queue,
                        self._request_queue,
                    )
                if run_reason is not None:
                    close_reason = run_reason
                elif self._signal_seen is not None:
                    close_reason = "shutdown"
                seed_error = await self._finish_seed(seed_task)
                seed_task = None
                if isinstance(seed_error, CloseSpider):
                    close_reason = seed_error.reason
                elif seed_error is not None:
                    raise seed_error
                elif close_reason == "finished":
                    pending = (
                        await self._task_queue.size()
                        + await self._request_queue.size()
                    )
                    if pending:
                        raise ResourceUnavailable(
                            f"crawl ended with {pending} item(s) still queued; "
                            "workers could not open sessions or the pool ran dry"
                        )
            except CloseSpider as exc:
                close_reason = exc.reason
            except BaseException:
                close_reason = "error"
                raise
            finally:
                await _cancel_task(stats_task)
                await _cancel_task(seed_task)
                # Documented contract: close_spider runs before the queues and
                # the purser are torn down.
                if spider_opened:
                    await self._call_close_spider(close_reason)
                await self._final_export()
                if self._request_queue is not None:
                    await self._request_queue.close()
                    self._request_queue = None
                if self._task_queue is not None:
                    await self._task_queue.close()
                    self._task_queue = None
                await self._close_resources()
                if feed_ready:
                    self._merge_feed()
                await self.signals.send(SPIDER_CLOSED, spider=self.spider, stats=self.stats)
            return self.stats.snapshot()
        finally:
            self._restore_signal_handlers()
            if handler is not None:
                logging.getLogger().removeHandler(handler)
                handler.close()

    def _make_event(self) -> Any:
        if self.mode == "process":
            ctx = multiprocessing.get_context(self.settings.mp_start_method)
            return ctx.Event()
        return threading.Event()

    def _install_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        handlers: list[tuple[int, Any]] = []
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            signum = getattr(signal, name, None)
            if signum is None:
                continue
            try:
                previous = signal.getsignal(signum)
                signal.signal(signum, self._handle_stop_signal)
            except (ValueError, OSError):  # pragma: no cover - platform specific
                continue
            handlers.append((signum, previous))
        self._signal_handlers = handlers

    def _restore_signal_handlers(self) -> None:
        handlers, self._signal_handlers = self._signal_handlers, []
        for signum, previous in handlers:
            with suppress(ValueError, OSError):
                signal.signal(signum, previous)

    def _handle_stop_signal(self, signum: int, frame: Any) -> None:
        self._signal_seen = signum
        logger.info("received signal %s; shutting down gracefully", signum)
        if self._run_stop is not None:
            self._run_stop.set()

    def _build_exporters(self) -> list[Any]:
        values = self.settings.stats_exporters
        if not values:
            return []
        exporters = build_components(values, self.settings)
        for exporter in exporters:
            if not hasattr(exporter, "export"):
                raise ConfigError(
                    "STATS_EXPORTERS entries must define export(stats); "
                    f"got {exporter!r}"
                )
        return exporters

    def _start_stats_task(self) -> asyncio.Task[None] | None:
        interval = float(self.settings.stats_interval or 0)
        if interval <= 0:
            return None
        return asyncio.create_task(self._stats_loop(interval))

    async def _stats_loop(self, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            await self._sample_once()

    async def _sample_once(self) -> None:
        await self._sample_pools()
        await self._sample_queues()
        await self._export_stats()
        if self.settings.getbool("LOG_ENABLED"):
            log_stats(self.stats, self.spider)

    async def _final_export(self) -> None:
        await self._sample_pools()
        await self._sample_queues()
        await self._export_stats()

    async def _sample_queues(self) -> None:
        if self._request_queue is not None:
            self.stats.set(
                "queue.request.ready", await self._request_queue.ready_size()
            )

    async def _sample_pools(self) -> None:
        if self.purser is None:
            return
        pools = getattr(self.purser, "pools", None)
        if not pools:
            return
        for name, pool in list(pools.items()):
            try:
                info = await maybe_await(pool.stats())
            except Exception:
                logger.debug("failed to sample pool %s", name, exc_info=True)
                continue
            prefix = f"pool.{name}."
            for key in ("total", "open", "active_leases", "waiting", "avg_health"):
                if key in info:
                    self.stats.set(f"{prefix}{key}", info[key])
            for state, count in (info.get("counts") or {}).items():
                self.stats.set(f"{prefix}counts.{state}", count)

    async def _export_stats(self) -> None:
        if not self._exporters:
            return
        snapshot = self.stats.snapshot()
        for exporter in self._exporters:
            try:
                await maybe_await(exporter.export(snapshot))
            except Exception:
                logger.exception(
                    "stats exporter %s failed", type(exporter).__name__
                )

    async def _call_open_spider(self) -> None:
        await maybe_await(self.spider.open_spider())

    async def _call_close_spider(self, reason: str) -> None:
        try:
            await maybe_await(self.spider.close_spider(reason))
        except Exception:
            logger.exception("spider.close_spider failed")

    async def _start_resources(self) -> None:
        legacy = getattr(self.spider, "resources", None)
        if legacy:
            raise ConfigError(
                "Spider.resources has been removed; construct pools inside "
                "start_resources(*, mode) and return the purser instance"
            )

        hook = getattr(self.spider, "start_resources", None)
        purser = None
        if hook is not None:
            purser = await maybe_await(hook(mode=self.mode))

        if purser is None:
            if self.settings.purser_mode in ("embedded", "local"):
                raise ConfigError(
                    f"purser_mode={self.settings.purser_mode!r} requires "
                    "start_resources to return a purser instance"
                )
            return

        validate_purser(
            purser,
            mode=self.mode,
            purser_mode=self.settings.purser_mode,
        )
        if not purser.started:
            await maybe_await(purser.start())
        self.purser = purser
        self._purser_handoff = handoff_from(purser)

    async def _close_resources(self) -> None:
        if self.purser is not None and self._purser_handoff is not None:
            try:
                await close_worker_purser(sync=self._purser_handoff.sync)
            except Exception:
                logger.exception("failed to close purser worker handles")
        if self._manager is not None:
            self._manager.shutdown()
            self._manager = None
        if self.purser is not None:
            purser, self.purser = self.purser, None
            self._purser_handoff = None
            try:
                await maybe_await(purser.close())
            except Exception:
                logger.exception("purser.close() failed")

    def _ensure_manager(self) -> Any:
        if self._manager is None:
            ctx = multiprocessing.get_context(self.settings.mp_start_method)
            self._manager = ctx.Manager()
        return self._manager

    def _build_task_queue(self) -> TaskQueue:
        if self.task_queue is not None:
            return self.task_queue
        if self.mode == "process":
            manager = self._ensure_manager()
            return SharedMemoryTaskQueue(
                manager.list(),
                manager.Lock(),
                order=self.settings.queue_order,
                delayed=manager.list(),
                processing=manager.dict(),
                deadline=manager.dict(),
                owners=manager.dict(),
                inflight_timeout=self.settings.inflight_timeout,
            )
        return MemoryTaskQueue(
            poll_interval=min(0.05, self.settings.claim_poll_interval),
            order=self.settings.queue_order,
        )

    def _build_request_queue(self) -> RequestQueue:
        if self.request_queue is not None:
            return self.request_queue
        if self.mode == "process":
            manager = self._ensure_manager()
            return SharedMemoryRequestQueue(
                manager.list(),
                manager.Lock(),
                manager.dict(),
                order=self.settings.queue_order,
                dedup_ttl=self.settings.request_dedup_ttl,
                dedup_capacity=self.settings.request_dedup_capacity,
                delayed=manager.list(),
                processing=manager.dict(),
                deadline=manager.dict(),
                owners=manager.dict(),
                claims=manager.list([0]),
                inflight_timeout=self.settings.inflight_timeout,
            )
        return make_request_queue(self.settings)

    async def _seed_start_requests(self, queue: RequestQueue) -> None:
        start_requests = self.spider.start_requests
        if getattr(start_requests, "__func__", None) is Spider.start_requests:
            # The base implementation builds requests per task from start_tasks.
            return

        if not accepts_no_required_args(start_requests):
            # A task-oriented override needs a Task; nothing to seed here.
            return
        async for result in iter_results(start_requests()):
            if not isinstance(result, Request):
                raise TypeError(
                    "start_requests() without a task must yield Request objects, "
                    f"got {type(result)!r}"
                )
            await queue.put(result)

    async def _stream_tasks(
        self,
        queue: TaskQueue,
        seeding_done: Any,
        stop_event: Any,
    ) -> None:
        if self._uses_seeded_requests():
            # The zero-argument override already seeded ``start_requests``;
            # tasks from ``start_urls``/``start_tasks`` would re-run it.
            seeding_done.set()
            return

        ctx = SpiderContext(
            spider=self.spider,
            settings=self.settings,
            session=None,
            purser=self.purser,
            stats=self.stats,
            signals=self.signals,
            worker_id="seed",
            runtime=None,
            downloader=None,
        )
        watermark = int(self.settings.task_seed_high_watermark)
        produced = 0
        try:
            results = await call_maybe_ctx(self.spider.start_tasks, ctx)
            async for result in iter_results(results):
                if stop_event.is_set():
                    return
                if isinstance(result, Task):
                    await queue.put(result)
                elif isinstance(result, Request):
                    raise TypeError(
                        "start_tasks must yield Task objects; build Requests in "
                        "start_requests(task, ctx)"
                    )
                elif isinstance(result, (Item, Mapping)):
                    raise TypeError("start_tasks must yield Task objects, not items")
                else:
                    raise TypeError(f"unsupported start_tasks result: {type(result)!r}")
                produced += 1
                if watermark > 0 and produced % 32 == 0:
                    while (
                        not stop_event.is_set()
                        and await queue.size() >= watermark
                    ):
                        await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            raise
        except BaseException:
            stop_event.set()
            raise
        finally:
            seeding_done.set()

    async def _finish_seed(self, task: asyncio.Task[None] | None) -> BaseException | None:
        if task is None:
            return None
        if not task.done():
            task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            return None
        except BaseException as exc:
            return exc
        return None

    def _prepare_feed(self) -> None:
        if not self.settings.feed_output:
            return
        self._feed_root = tempfile.mkdtemp(prefix="pcrawl-feed-")
        self.settings.feed_temp_dir = self._feed_root

    def _merge_feed(self) -> None:
        root = self._feed_root
        if root is None or not self.settings.feed_output:
            return
        try:
            from .feed import merge_feeds

            merge_feeds(
                root,
                self.settings.feed_output,
                append=self.settings.feed_append,
                format=self.settings.feed_format,
                encoding=self.settings.feed_encoding,
            )
        finally:
            shutil.rmtree(root, ignore_errors=True)
            self._feed_root = None
            self.settings.feed_temp_dir = None

    async def _run_in_process(
        self,
        task_queue: TaskQueue,
        request_queue: RequestQueue,
    ) -> str | None:
        if self.mode == "thread":
            return await self._run_threads(task_queue, request_queue)

        stop_event = self._run_stop
        count = 1 if self.mode == "inline" else self.settings.workers
        # Workers share one event loop here, so a single throttle enforces
        # per-domain limits across them; other modes get a coordinator too.
        self._throttle = InLoopThrottle(self.settings)
        runtimes = [
            self._new_runtime(
                task_queue,
                request_queue,
                f"{self.settings.name}-{index}",
                external_stop=stop_event,
                spider=self.spider,
                throttle=self._throttle,
            )
            for index in range(count)
        ]
        await asyncio.gather(*(runtime.run() for runtime in runtimes))
        return self._first_close_reason(runtimes)

    async def _run_threads(
        self,
        task_queue: TaskQueue,
        request_queue: RequestQueue,
    ) -> str | None:
        errors: list[BaseException] = []
        close_reasons: list[str] = []
        stop_event = self._run_stop
        throttle = InLoopThrottle(self.settings)
        proxy = ThreadThrottleProxy(asyncio.get_running_loop(), throttle)

        def target(index: int) -> None:
            try:
                runtime = self._new_runtime(
                    task_queue,
                    request_queue,
                    f"{self.settings.name}-thread-{index}",
                    external_stop=stop_event,
                    throttle=proxy,
                )
                asyncio.run(runtime.run())
                if runtime.close_reason is not None:
                    close_reasons.append(runtime.close_reason)
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        threads = [
            threading.Thread(target=target, args=(index,), name=f"pcrawl-{index}")
            for index in range(self.settings.workers)
        ]
        for thread in threads:
            thread.start()
        while any(thread.is_alive() for thread in threads):
            await asyncio.sleep(0.05)
        for thread in threads:
            thread.join()
        if errors:
            raise errors[0]
        return close_reasons[0] if close_reasons else None

    @staticmethod
    def _first_close_reason(runtimes: list[WorkerRuntime]) -> str | None:
        for runtime in runtimes:
            if runtime.close_reason is not None:
                return runtime.close_reason
        return None

    def _new_runtime(
        self,
        task_queue: TaskQueue,
        request_queue: RequestQueue,
        worker_id: str,
        external_stop: Any = None,
        spider: Spider | None = None,
        throttle: Any = None,
    ) -> WorkerRuntime:
        if spider is None:
            spider = self.spider_cls(**self.spider_args)
        spider.settings = self.settings
        shared = self.mode in ("inline", "async")
        return WorkerRuntime(
            spider=spider,
            settings=self.settings,
            task_queue=task_queue,
            request_queue=request_queue,
            purser=self.purser if shared else None,
            handoff=None if shared else self._purser_handoff,
            worker_id=worker_id,
            signals=self.signals,
            stats=self.stats,
            external_stop=external_stop,
            normalize_callbacks=self.mode in ("thread", "process"),
            seeding_done=self._seeding_done,
            throttle=throttle,
        )

    async def _run_process(
        self,
        task_queue: TaskQueue,
        request_queue: RequestQueue,
    ) -> str | None:
        if self.settings.purser_mode == "embedded":
            raise ConfigError("process mode cannot use an embedded purser; use local or off")

        ctx = cast(
            "multiprocessing.context.DefaultContext",
            multiprocessing.get_context(self.settings.mp_start_method),
        )
        stop_event = self._run_stop
        seeding_done = self._seeding_done
        if isinstance(task_queue, SharedMemoryTaskQueue):
            tq_config = shared_task_queue_config(task_queue)
        else:
            raise ConfigError(
                "process mode requires a shared-memory task queue; "
                "pass task_queue=None to let the engine choose"
            )
        if isinstance(request_queue, SharedMemoryRequestQueue):
            rq_config = shared_request_queue_config(request_queue)
        else:
            raise ConfigError(
                "process mode requires a shared-memory request queue; "
                "pass request_queue=None to let the engine choose"
            )
        throttle_config = process_throttle_config(self._ensure_manager())
        stats_queue = ctx.Queue()
        close_reason_queue = ctx.Queue()

        worker_config = {
            "settings": self.settings.to_dict(),
            "spider_path": object_path(self.spider_cls),
            "spider_args": dict(self.spider_args),
            "task_queue": tq_config,
            "request_queue": rq_config,
            "purser": (
                None if self._purser_handoff is None else self._purser_handoff.to_config()
            ),
            "stop_event": stop_event,
            "seeding_done": seeding_done,
            "throttle": throttle_config,
            "stats_queue": stats_queue,
            "close_reason_queue": close_reason_queue,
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
                if stop_event.is_set() or not alive:
                    break
                await asyncio.sleep(0.05)
        except KeyboardInterrupt:
            stop_event.set()
        finally:
            deadline = time.monotonic() + self.settings.shutdown_timeout
            for process in slots:
                if process is None:
                    continue
                remaining = max(0.0, deadline - time.monotonic())
                process.join(timeout=remaining)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5)
            self._drain_stats(stats_queue)
            stats_queue.close()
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
        for queue in (self._task_queue, self._request_queue):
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


async def _cancel_task(task: asyncio.Task[Any] | None) -> None:
    if task is None:
        return
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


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
    reporter = _StatsDeltaSender(stats, stats_queue) if stats_queue is not None else None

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
            runtime = WorkerRuntime(
                spider=spider,
                settings=settings,
                task_queue=task_queue,
                request_queue=request_queue,
                handoff=handoff,
                worker_id=f"{settings.name}-proc-{os.getpid()}-{index}",
                stats=stats,
                external_stop=config["stop_event"],
                normalize_callbacks=True,
                seeding_done=config.get("seeding_done"),
                throttle=throttle,
            )
            await runtime.run()
        finally:
            await _cancel_task(report_task)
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
