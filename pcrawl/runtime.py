from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, cast
from urllib.parse import urlsplit

from .downloader import build_downloader
from .exceptions import CloseSpider, IgnoreRequest, SyntaxMismatch
from .http import Request, RequestFailure, Response
from .item import Item
from .log import logformatter_adapter
from .logformatter import build_logformatter
from .middleware import DownloaderMiddlewareManager, SpiderMiddlewareManager
from .pipeline import PipelineManager
from .purser_support import (
    PurserHandoff,
    exhausted_errors,
    lease_lost_errors,
    limit_errors,
    open_worker_purser,
    quota_outcome,
)
from .queue import RequestQueue, TaskQueue
from .robots import RobotsPolicy, bypasses_robots
from .session import WorkerSession
from .settings import Settings
from .signals import (
    ITEM_SCRAPED,
    REQUEST_DROPPED,
    REQUEST_FAILED,
    REQUEST_RECEIVED,
    REQUEST_SUCCEEDED,
    SESSION_CLOSED,
    SESSION_OPENED,
    TASK_DROPPED,
    TASK_FAILED,
    TASK_RECEIVED,
    TASK_SUCCEEDED,
    WORKER_STARTED,
    WORKER_STOPPED,
    SignalManager,
)
from .spider import SpiderContext, SpiderInstance, SyncSpiderContext
from .stats import Stats
from .task import Task
from .throttle import InLoopThrottle
from .utils import (
    Caller,
    resolve_callable,
    serialize_callable,
)

logger = logging.getLogger("pcrawl.runtime")

# The backpressure valve resumes production only after this many consecutive
# polls show no claims landing: a single stalled sample can just be a worker
# between claims, not a deadlock.
_BACKPRESSURE_STABLE_ROUNDS = 3

SpiderCtx = SpiderContext | SyncSpiderContext


@dataclass
class RuntimeConfig:
    """Everything a ``WorkerRuntime`` needs, assembled identically in every mode.

    The engine (inline/thread) and the spawned worker (process) previously
    picked ``caller``'s ``offload_sync`` and ``normalize_callbacks`` on their
    own, which made the two constructions drift apart. Both now describe the
    worker here and let ``build`` apply one policy.
    """

    settings: Settings
    task_queue: TaskQueue
    request_queue: RequestQueue
    purser: Any = None
    handoff: PurserHandoff | None = None
    signals: SignalManager | None = None
    stats: Stats | None = None
    external_stop: Any = None
    seeding_done: Any = None
    throttle: Any = None
    offload_sync: bool = False
    normalize_callbacks: bool = False

    def build(self, spider: SpiderInstance, worker_id: str) -> WorkerRuntime:
        spider.settings = self.settings
        return WorkerRuntime(
            spider=spider,
            settings=self.settings,
            task_queue=self.task_queue,
            request_queue=self.request_queue,
            purser=self.purser,
            handoff=self.handoff,
            worker_id=worker_id,
            signals=self.signals,
            stats=self.stats,
            external_stop=self.external_stop,
            caller=Caller(spider.syntax, offload_sync=self.offload_sync),
            normalize_callbacks=self.normalize_callbacks,
            seeding_done=self.seeding_done,
            throttle=self.throttle,
        )


class WorkerRuntime:
    def __init__(
        self,
        *,
        spider: SpiderInstance,
        settings: Settings,
        task_queue: TaskQueue,
        request_queue: RequestQueue,
        purser: Any = None,
        handoff: PurserHandoff | None = None,
        worker_id: str,
        signals: SignalManager | None = None,
        stats: Stats | None = None,
        external_stop: Any = None,
        caller: Caller | None = None,
        normalize_callbacks: bool = False,
        seeding_done: Any = None,
        throttle: Any = None,
    ) -> None:
        self.spider = spider
        self.settings = settings
        self.task_queue = task_queue
        self.request_queue = request_queue
        self.purser = purser
        self.handoff = handoff
        self.worker_id = worker_id
        self.signals = signals or SignalManager()
        self.stats = stats or Stats()
        self.external_stop = external_stop
        self.caller = caller or Caller(spider.syntax)
        self.normalize_callbacks = normalize_callbacks
        self.seeding_done = seeding_done
        self.close_reason: str | None = None
        self._session_close_reason: str | None = None
        self.logformatter = build_logformatter(settings)
        self._stop = False
        self._prefer_request = False
        self.downloader: Any = None
        self.downloader_middlewares: DownloaderMiddlewareManager | None = None
        self.spider_middlewares: SpiderMiddlewareManager | None = None
        self.pipelines: PipelineManager | None = None
        self.session: WorkerSession | None = None
        self.throttle = throttle or InLoopThrottle(settings)
        self.robots: RobotsPolicy | None = None
        self._retry_codes = frozenset(
            int(code) for code in settings.request_retry_http_codes
        )
        self._exhausted: tuple[type[BaseException], ...] = ()
        self._lease_lost: tuple[type[BaseException], ...] = ()
        self._limit: tuple[type[BaseException], ...] = ()
        self._session_abort: tuple[type[BaseException], ...] = ()
        self._inflight_tasks: dict[str, Task] = {}
        self._inflight_requests: dict[str, Request] = {}
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._domains: dict[str, str] = {}
        if purser is not None:
            self._exhausted = exhausted_errors()
            self._lease_lost = lease_lost_errors()
            self._limit = limit_errors()
            self._session_abort = self._lease_lost + self._limit

    def stop(self) -> None:
        self._stop = True

    def request_close(self, reason: str) -> None:
        if self.close_reason is None:
            self.close_reason = reason
        self._stop = True
        if self.external_stop is not None:
            self.external_stop.set()

    def _should_stop(self) -> bool:
        if self._stop:
            return True
        return self.external_stop is not None and self.external_stop.is_set()

    def _seeding_finished(self) -> bool:
        return self.seeding_done is None or self.seeding_done.is_set()

    @staticmethod
    def _portable_callback(value: Any) -> Any:
        if isinstance(value, dict):
            return value
        if inspect.ismethod(value) or isinstance(value, functools.partial):
            return serialize_callable(value)
        return value

    def _adopt_request(self, request: Request) -> Request:
        callback = self._portable_callback(request.callback)
        errback = self._portable_callback(request.errback)
        if callback is request.callback and errback is request.errback:
            return request
        return request.copy(callback=callback, errback=errback)

    async def run(self) -> None:
        self.purser = await self._ensure_purser()
        self.downloader = build_downloader(self.settings, self.throttle)
        if self.settings.robotstxt_obey:
            self.robots = RobotsPolicy(self.settings, self.downloader)
        self.downloader_middlewares = DownloaderMiddlewareManager(
            self.settings, self.caller
        )
        self.spider_middlewares = SpiderMiddlewareManager(self.settings, self.caller)
        self.pipelines = PipelineManager(self.settings, self.caller)
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        await self.downloader_middlewares.open()
        await self.pipelines.open(self.spider)
        await self.signals.send(
            WORKER_STARTED, caller=self.caller, worker_id=self.worker_id, spider=self.spider
        )

        try:
            while not self._should_stop():
                if (
                    not self.settings.keep_alive
                    and self._seeding_finished()
                    and await self._pending_size() == 0
                ):
                    break
                session = await self._open_session_with_retry()
                if session is None:
                    break
                self.session = session
                self._session_close_reason = None
                idle = False
                try:
                    idle = await self._run_session(session)
                finally:
                    await self._close_session(
                        session,
                        self._session_close_reason
                        or self.close_reason
                        or "worker_loop",
                    )
                    self.session = None
                if idle:
                    break
        finally:
            await self._cancel_heartbeat()
            await self._nack_inflight()
            if self.pipelines is not None:
                await self.pipelines.close(self.spider)
            if self.downloader_middlewares is not None:
                await self.downloader_middlewares.close()
            if self.downloader is not None:
                await self.downloader.close()
            await self.signals.send(
                WORKER_STOPPED,
                caller=self.caller,
                worker_id=self.worker_id,
                spider=self.spider,
            )

    async def _heartbeat_loop(self) -> None:
        interval = max(0.05, float(self.settings.inflight_timeout) / 3)
        while True:
            await asyncio.sleep(interval)
            if self._inflight_tasks:
                await self.task_queue.heartbeat(tuple(self._inflight_tasks))
            if self._inflight_requests:
                await self.request_queue.heartbeat(tuple(self._inflight_requests))

    async def _cancel_heartbeat(self) -> None:
        task, self._heartbeat_task = self._heartbeat_task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def _nack_inflight(self) -> None:
        """Return work claimed by this worker before it stops.

        Without this a graceful stop leaves items in the queue's in-flight
        table until their deadline expires.
        """

        tasks, self._inflight_tasks = self._inflight_tasks, {}
        for task in tasks.values():
            try:
                await self.task_queue.nack(task)
            except Exception:
                logger.exception("failed to nack in-flight task %s", task.id)
        requests, self._inflight_requests = self._inflight_requests, {}
        for request in requests.values():
            try:
                await self.request_queue.nack(request)
            except Exception:
                logger.exception("failed to nack in-flight request %s", request.url)

    async def _ensure_purser(self) -> Any:
        """Attach a worker handle when the engine passed a handoff."""

        if self.purser is not None:
            return self.purser
        if self.handoff is None:
            return None
        self.purser = await open_worker_purser(
            self.handoff.address,
            self.handoff.typed_resource_types(),
            self.handoff.pools,
            self.handoff.sync,
        )
        self._exhausted = exhausted_errors()
        self._lease_lost = lease_lost_errors()
        self._limit = limit_errors()
        self._session_abort = self._lease_lost + self._limit
        return self.purser

    async def _pending_size(self) -> int:
        return await self.task_queue.size() + await self.request_queue.size()

    async def _open_session_with_retry(self) -> WorkerSession | None:
        attempts = 0
        max_attempts = max(0, int(self.settings.resource_retries))
        backoff = 0.5
        while not self._should_stop():
            try:
                return await self._open_session()
            except CloseSpider as exc:
                self.request_close(exc.reason)
                return None
            except self._lease_lost as exc:
                attempts += 1
                logger.warning("session resource lost during open: %s", exc)
            except (self._exhausted + self._limit) as exc:
                logger.info("waiting for resources: %s", exc)
                if self.settings.keep_alive:
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 5.0)
                    continue
                attempts += 1
            if attempts > max_attempts:
                logger.error(
                    "worker %s gave up opening a session after %s attempts",
                    self.worker_id,
                    attempts,
                )
                return None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 5.0)
        return None

    async def _open_session(self) -> WorkerSession:
        session = WorkerSession(worker_id=self.worker_id)
        if self.downloader is not None:
            self.downloader.cookies = session.cookies
        ctx = self._context(session)
        try:
            await self.caller.call(self.spider.open_session, ctx=ctx, ctx_leading=True)
        except self._limit:
            await session.release_all(
                caller=self.caller, outcome=quota_outcome()
            )
            raise
        except BaseException:
            await session.release_all(caller=self.caller)
            raise

        await self.signals.send(
            SESSION_OPENED,
            caller=self.caller,
            worker_id=self.worker_id,
            session=session,
        )
        return session

    async def _close_session(self, session: WorkerSession, reason: str) -> None:
        ctx = self._context(session)
        try:
            await self.caller.call(
                self.spider.close_session, reason, ctx=ctx, ctx_leading=True
            )
        except SyntaxMismatch:
            raise
        except Exception:
            logger.exception("spider.close_session failed")
        finally:
            if self.downloader is not None:
                self.downloader.cookies = None
            await session.release_all(caller=self.caller)
            await self.signals.send(
                SESSION_CLOSED,
                caller=self.caller,
                worker_id=self.worker_id,
                session=session,
            )

    def _context(self, session: WorkerSession | None) -> SpiderCtx:
        cls = SpiderContext if self.caller.syntax == "async" else SyncSpiderContext
        return cls(
            spider=self.spider,
            settings=self.settings,
            session=session,
            purser=self.purser,
            stats=self.stats,
            signals=self.signals,
            worker_id=self.worker_id,
            runtime=self,
            downloader=self.downloader,
        )

    async def _claim_next(
        self,
        routes: set[str] | None,
        timeout: float,
    ) -> tuple[str, Any] | None:
        """Round-robin between task and request queues."""

        deadline = time.monotonic() + max(0.0, timeout)
        per_try = min(0.1, max(0.01, self.settings.claim_poll_interval / 2))
        while not self._should_stop():
            # A ready item is a pure in-memory check on every backend, so
            # probe both queues without paying for a blocking wait.
            claimed = await self._claim_ready(routes)
            if claimed is not None:
                return claimed
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            wait = min(per_try, remaining)
            if self._prefer_request:
                request = await self.request_queue.claim(routes, timeout=wait)
                if request is not None:
                    self._prefer_request = False
                    return "request", request
            else:
                task = await self.task_queue.claim(routes, timeout=wait)
                if task is not None:
                    self._prefer_request = True
                    return "task", task
            # Alternate the queue that gets the blocking wait so a slow
            # producer on one side cannot starve the other.
            self._prefer_request = not self._prefer_request
        return None

    async def _claim_ready(self, routes: set[str] | None) -> tuple[str, Any] | None:
        if self._prefer_request:
            request = await self.request_queue.claim(routes, timeout=0.0)
            if request is not None:
                self._prefer_request = False
                return "request", request
            task = await self.task_queue.claim(routes, timeout=0.0)
            if task is not None:
                self._prefer_request = True
                return "task", task
            return None
        task = await self.task_queue.claim(routes, timeout=0.0)
        if task is not None:
            self._prefer_request = True
            return "task", task
        request = await self.request_queue.claim(routes, timeout=0.0)
        if request is not None:
            self._prefer_request = False
            return "request", request
        return None

    async def _run_session(self, session: WorkerSession) -> bool:
        """Run one session; return ``True`` when it only ran out of work."""

        ctx = self._context(session)
        routes = await self.caller.call(
            self.spider.session_routes, ctx=ctx, ctx_leading=True
        )
        idle_since: float | None = None

        while not self._should_stop():
            reason = self._recycle_reason(session)
            if reason is not None:
                self._session_close_reason = reason
                return False
            claimed = await self._claim_next(
                routes,
                timeout=self.settings.claim_poll_interval,
            )
            if claimed is None:
                if self.settings.keep_alive or not self._seeding_finished():
                    continue
                if idle_since is None:
                    idle_since = time.monotonic()
                elif time.monotonic() - idle_since >= self.settings.idle_timeout:
                    return True
                continue

            idle_since = None
            kind, item = claimed
            if kind == "request" and self.normalize_callbacks:
                item = self._adopt_request(item)
            if kind == "task":
                self._inflight_tasks[item.id] = item
                try:
                    await self._process_task(item, ctx)
                except self._session_abort as exc:
                    await self._invalidate_session(session, exc)
                    await self.task_queue.nack(item, delay=0.0)
                    logger.warning("task %s requeued after session abort: %s", item.id, exc)
                    return False
                except SyntaxMismatch:
                    raise
                except Exception as exc:
                    await self._retry_or_drop(item, exc, ctx)
                finally:
                    self._inflight_tasks.pop(item.id, None)
                continue

            self._inflight_requests[item.id] = item
            try:
                await self._process_request(item, ctx)
            except IgnoreRequest:
                self.stats.inc("request_ignored")
                await self.request_queue.ack(item)
            except self._session_abort as exc:
                await self._invalidate_session(session, exc)
                await self.request_queue.nack(item, delay=0.0)
                logger.warning(
                    "request %s requeued after session abort: %s", item.url, exc
                )
                return False
            except Exception:
                logger.exception("request %s callback failed", item.url)
                raise
            finally:
                self._inflight_requests.pop(item.id, None)
        return False

    async def _invalidate_session(
        self, session: WorkerSession, exc: BaseException
    ) -> None:
        if isinstance(exc, self._limit):
            session.invalidate(quota_outcome())
            self._session_close_reason = f"quota_exhausted:{type(exc).__name__}"
        else:
            session.invalidate()
            self._session_close_reason = f"lease_lost:{type(exc).__name__}"

    @staticmethod
    def _recycle_reason(session: WorkerSession) -> str | None:
        if session.invalidated:
            outcome = getattr(session.outcome, "value", session.outcome)
            return f"session_invalidated:{outcome}" if outcome else "session_invalidated"
        return None

    async def _process_task(self, task: Task, ctx: SpiderCtx) -> None:
        claimed = task
        self.stats.inc("task_received")
        await self.signals.send(
            TASK_RECEIVED, caller=self.caller, task=claimed, worker_id=self.worker_id
        )
        assert self.spider_middlewares is not None
        processed = claimed
        try:
            processed = await self.spider_middlewares.process_task(
                claimed, self.spider, ctx
            )
            results = self.caller.results(self.spider.start_requests, processed, ctx=ctx)
            await self._consume(results, ctx, parent_task_id=claimed.id)
        except CloseSpider as exc:
            await self.task_queue.ack(claimed)
            self.request_close(exc.reason)
            return
        except IgnoreRequest:
            self.stats.inc("task_ignored")
            await self.task_queue.ack(claimed)
            return
        self.stats.inc("task_succeeded")
        await self.task_queue.ack(claimed)
        await self.signals.send(
            TASK_SUCCEEDED, caller=self.caller, task=processed, worker_id=self.worker_id
        )

    async def _retry_or_drop(self, task: Task, exc: BaseException, ctx: SpiderCtx) -> None:
        max_retries = (
            task.max_retries
            if task.max_retries is not None
            else self.settings.task_max_retries
        )
        task.retries += 1
        try:
            await self.caller.call(self.spider.on_task_error, task, exc, ctx=ctx)
        except SyntaxMismatch:
            raise
        except Exception:
            logger.exception("spider.on_task_error failed")
        await self.signals.send(
            TASK_FAILED,
            caller=self.caller,
            task=task,
            exception=exc,
            worker_id=self.worker_id,
        )
        if task.retries <= max_retries:
            self.stats.inc("task_retried")
            await self.task_queue.nack(task, delay=self.settings.task_retry_delay)
            logger.warning(
                "task %s failed (retry %s/%s): %s",
                task.id,
                task.retries,
                max_retries,
                exc,
            )
        else:
            self.stats.inc("task_dropped")
            await self.task_queue.ack(task)
            await self._notify_task_dropped(task, exc, ctx)
            logger.error(
                "task %s dropped after retries: %s",
                task.id,
                exc,
                exc_info=(type(exc), exc, exc.__traceback__),
            )

    async def _notify_task_dropped(
        self,
        task: Task,
        exc: BaseException,
        ctx: SpiderCtx,
    ) -> None:
        try:
            await self.caller.call(self.spider.on_task_dropped, task, exc, ctx=ctx)
        except SyntaxMismatch:
            raise
        except Exception:
            logger.exception("spider.on_task_dropped failed")
        await self.signals.send(
            TASK_DROPPED,
            caller=self.caller,
            task=task,
            exception=exc,
            worker_id=self.worker_id,
        )

    async def _process_request(self, request: Request, ctx: SpiderCtx) -> None:
        self.stats.inc("request_received")
        await self.signals.send(
            REQUEST_RECEIVED,
            caller=self.caller,
            request=request,
            worker_id=self.worker_id,
        )
        await self._handle_request(request, ctx)

    async def _handle_request(self, request: Request, ctx: SpiderCtx) -> None:
        assert self.downloader_middlewares is not None
        assert self.downloader is not None

        if (
            self.robots is not None
            and not bypasses_robots(request)
            and not await self.robots.allowed(request.url)
        ):
            self.stats.inc("request_robotstxt_forbidden")
            await self.request_queue.ack(request)
            logger.info("robots.txt disallows %s", request.url)
            return

        try:
            response = await self._download_with_middlewares(request, ctx)
        except CloseSpider as exc:
            await self.request_queue.ack(request)
            self.request_close(exc.reason)
            return
        except IgnoreRequest:
            self.stats.inc("request_ignored")
            await self.request_queue.ack(request)
            return
        except self._session_abort:
            raise
        except SyntaxMismatch:
            raise
        except Exception as exc:
            await self._on_request_error(request, exc, ctx)
            return

        if isinstance(response, Request):
            if not response.parent_task_id:
                response.parent_task_id = request.parent_task_id
            await self._await_request_room()
            if not await self.request_queue.put(response):
                self.stats.inc("request_filtered")
            await self.request_queue.ack(request)
            return

        self._log(self.logformatter.crawled(request, response, self.spider))

        if response.status in self._retry_http_codes():
            await self._on_request_error(request, None, ctx, response=response)
            return

        callback = resolve_callable(self.spider, request.callback, self.spider.parse)
        try:
            results = self.caller.results(
                callback, response, ctx=ctx, kwargs=request.cb_kwargs
            )
            await self._consume(results, ctx, parent_task_id=request.parent_task_id)
        except CloseSpider as exc:
            await self.request_queue.ack(request)
            self.request_close(exc.reason)
            return
        except IgnoreRequest:
            self.stats.inc("request_ignored")
            await self.request_queue.ack(request)
            return
        except self._session_abort:
            raise
        except SyntaxMismatch:
            raise
        except Exception as exc:
            await self.request_queue.ack(request)
            self.stats.inc("request_failed")
            self._count_domain(request.url, "failed")
            await self.signals.send(
                REQUEST_FAILED,
                caller=self.caller,
                request=request,
                exception=exc,
                response=response,
                worker_id=self.worker_id,
            )
            if self.settings.callback_exceptions_fatal:
                raise
            logger.exception(
                "request %s callback failed; result dropped", request.url
            )
            self.stats.inc("request_dropped")
            self._count_domain(request.url, "dropped")
            failure = RequestFailure(
                request=request,
                exception=exc,
                response=response,
                retries=request.retries,
            )
            await self._notify_request_dropped(request, failure, ctx)
            return

        self.stats.inc("request_succeeded")
        self._count_domain(request.url, "succeeded")
        await self.request_queue.ack(request)
        await self.signals.send(
            REQUEST_SUCCEEDED,
            caller=self.caller,
            request=request,
            worker_id=self.worker_id,
        )

    def _log(self, logkws: Mapping[str, Any] | None) -> None:
        if not logkws:
            return
        level, msg, *args = logformatter_adapter(logkws)
        self.spider.logger.log(level, msg, *args)

    def _count_domain(self, url: str, event: str) -> None:
        host = urlsplit(url).netloc.lower()
        if not host:
            return
        label = self._domains.get(host)
        if label is None:
            label = "other" if len(self._domains) >= 1000 else host
            if label == host:
                self._domains[host] = host
        self.stats.inc(f"domain.{label}.{event}")

    async def _notify_request_dropped(
        self,
        request: Request,
        failure: RequestFailure,
        ctx: SpiderCtx,
    ) -> None:
        try:
            await self.caller.call(self.spider.on_request_dropped, request, failure, ctx=ctx)
        except SyntaxMismatch:
            raise
        except Exception:
            logger.exception("spider.on_request_dropped failed")
        await self.signals.send(
            REQUEST_DROPPED,
            caller=self.caller,
            request=request,
            failure=failure,
            worker_id=self.worker_id,
        )

    def _retry_http_codes(self) -> frozenset[int]:
        return self._retry_codes

    def _retry_delay(self, response: Response | None) -> float:
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after is None:
                retry_after = response.headers.get("retry-after")
            if retry_after is not None:
                try:
                    seconds = float(retry_after)
                except ValueError:
                    seconds = 0.0
                if seconds > 0:
                    return min(seconds, self.settings.request_retry_max_delay)
        return max(0.0, self.settings.request_retry_delay)

    async def _on_request_error(
        self,
        request: Request,
        exc: BaseException | None,
        ctx: SpiderCtx,
        response: Response | None = None,
    ) -> None:
        max_retries = (
            request.max_retries
            if request.max_retries is not None
            else self.settings.request_max_retries
        )
        max_retries = max(0, max_retries)
        failure = RequestFailure(
            request=request,
            exception=exc,
            response=response,
            retries=request.retries,
        )
        await self.signals.send(
            REQUEST_FAILED,
            caller=self.caller,
            request=request,
            exception=exc,
            response=response,
            worker_id=self.worker_id,
        )
        errback = resolve_callable(self.spider, request.errback, None)
        if errback is not None:
            try:
                results = self.caller.results(errback, failure, ctx=ctx)
                await self._consume(results, ctx, parent_task_id=request.parent_task_id)
            except CloseSpider as close_exc:
                await self.request_queue.ack(request)
                self.request_close(close_exc.reason)
                return
            except self._session_abort:
                raise
            except SyntaxMismatch:
                raise
            except Exception:
                logger.exception("errback failed for request %s", request.url)
            self.stats.inc("request_failed")
            self._count_domain(request.url, "failed")
            await self.request_queue.ack(request)
            return

        if request.retries < max_retries:
            request.retries += 1
            delay = self._retry_delay(response)
            request.priority += self.settings.request_retry_priority_adjust
            self.stats.inc("request_retried")
            self._count_domain(request.url, "retried")
            await self.request_queue.nack(request, delay=delay)
            reason = exc if exc is not None else (
                f"HTTP {response.status}" if response is not None else "unknown"
            )
            logger.warning(
                "request %s failed (retry %s/%s): %s",
                request.url,
                request.retries,
                max_retries,
                reason,
            )
            return

        self.stats.inc("request_dropped")
        self._count_domain(request.url, "dropped")
        await self.request_queue.ack(request)
        self._log(self.logformatter.dropped(request, exc, response, self.spider))
        logger.warning(
            "request %s dropped after %s retries: %s",
            request.url,
            request.retries,
            exc or (f"HTTP {response.status}" if response is not None else "unknown"),
        )
        await self._notify_request_dropped(request, failure, ctx)

    async def _await_request_room(self) -> None:
        """Apply ``request_high_watermark`` before queueing new requests.

        The valve only pauses while the claim count is advancing: a worker
        that pauses is also a consumer, so if every worker pauses nothing
        drains the queue and the crawl would stall.  Production resumes only
        after several consecutive samples show an unchanged claim count, so a
        single quiet poll interval is not mistaken for a stall.

        With a single worker the producer is the only consumer, so the valve
        is skipped outright.
        """

        watermark = self.settings.request_high_watermark
        if watermark <= 0 or self.settings.workers <= 1:
            return
        stable = 0
        while await self.request_queue.ready_size() >= watermark:
            claims = await self.request_queue.claimed_count()
            await asyncio.sleep(self.settings.claim_poll_interval)
            if await self.request_queue.claimed_count() == claims:
                stable += 1
                if stable >= _BACKPRESSURE_STABLE_ROUNDS:
                    return
            else:
                stable = 0

    async def _consume(
        self,
        results: Any,
        ctx: SpiderCtx,
        parent_task_id: str | None = None,
    ) -> None:
        async for result in results:
            if isinstance(result, Task):
                if not result.id:
                    result.id = Task().id
                if not await self.task_queue.put(result):
                    self.stats.inc("task_filtered")
            elif isinstance(result, Request):
                if not result.parent_task_id:
                    result.parent_task_id = parent_task_id
                await self._await_request_room()
                if not await self.request_queue.put(result):
                    self.stats.inc("request_filtered")
            elif isinstance(result, Item):
                await self._process_item(result, ctx)
            elif isinstance(result, Mapping):
                await self._process_item(Item.from_mapping(result), ctx)
            else:
                raise TypeError(
                    f"unsupported spider result {type(result)!r}; "
                    "expected Task, Request, Item or mapping"
                )

    async def _process_item(self, item: Item, ctx: SpiderCtx) -> None:
        assert self.spider_middlewares is not None
        assert self.pipelines is not None
        item = await self.spider_middlewares.process_item(item, self.spider, ctx)
        item = await self.pipelines.process_item(item, self.spider, ctx)
        self.stats.inc("item_scraped")
        await self.signals.send(
            ITEM_SCRAPED, caller=self.caller, item=item, worker_id=self.worker_id
        )

    async def _download_with_middlewares(
        self,
        request: Request,
        ctx: SpiderCtx,
    ) -> Response | Request:
        assert self.downloader_middlewares is not None
        assert self.downloader is not None

        result = await self.downloader_middlewares.process_request(request, self.spider, ctx)
        if isinstance(result, Response):
            response: Response | Request = result
        elif isinstance(result, Request):
            return result
        else:
            try:
                response = await self.downloader.fetch(request)
            except Exception as exc:
                recovered = await self.downloader_middlewares.process_exception(
                    request, exc, self.spider, ctx
                )
                if isinstance(recovered, (Response, Request)):
                    response = recovered
                else:
                    raise

        if isinstance(response, Request):
            return response
        processed = await self.downloader_middlewares.process_response(
            request, response, self.spider, ctx
        )
        return cast("Response | Request", processed)
