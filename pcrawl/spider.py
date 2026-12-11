from __future__ import annotations

import inspect
import logging
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from .exceptions import ConfigError
from .http import Request, Response
from .item import Item
from .log import SpiderLoggerAdapter
from .session import WorkerSession
from .settings import Settings
from .task import Task
from .utils import SpiderSyntax

if TYPE_CHECKING:
    from .protocols import Downloader
    from .runtime import WorkerRuntime
    from .signals import SignalManager
    from .stats import Stats

ExecutionMode = Literal["inline", "thread", "process"]

#: Hooks whose syntax is governed by the spider base class.
HOOK_NAMES: tuple[str, ...] = (
    "start_tasks",
    "start_requests",
    "parse",
    "open_spider",
    "close_spider",
    "open_session",
    "close_session",
    "session_routes",
    "start_resources",
    "on_task_error",
    "on_task_dropped",
    "on_request_dropped",
)


@dataclass
class _ContextBase:
    """Per-worker context passed to Spider hooks and callbacks."""

    spider: Any
    settings: Settings
    session: WorkerSession | None
    purser: Any
    stats: Stats
    signals: SignalManager
    worker_id: str
    runtime: WorkerRuntime | None
    downloader: Downloader | None

    def _require_session(self, message: str) -> WorkerSession:
        if self.session is None:
            raise ConfigError(message)
        return self.session

    @property
    def user(self) -> dict[str, Any]:
        return self._require_session(
            "ctx.user is only available inside a worker session"
        ).user


@dataclass
class SpiderContext(_ContextBase):
    """Async-syntax context: ``await ctx.invalidate(outcome)``."""

    async def invalidate(self, outcome: Any = None) -> None:
        """Recycle the session once the current task/request finishes.

        Use this for account anomalies, manual bans or exhausted quotas. The
        in-flight work completes; the worker then closes the session, releases
        its leases and opens a fresh one.
        """

        self._require_session(
            "ctx.invalidate requires a worker session"
        ).invalidate(outcome)


@dataclass
class SyncSpiderContext(_ContextBase):
    """Blocking-syntax context: ``ctx.invalidate(outcome)``."""

    def invalidate(self, outcome: Any = None) -> None:
        """Recycle the session once the current task/request finishes."""

        self._require_session(
            "ctx.invalidate requires a worker session"
        ).invalidate(outcome)


def _hook_function(raw: Any) -> Any:
    if isinstance(raw, (staticmethod, classmethod)):
        return raw.__func__
    return raw


def _is_async_hook(func: Any) -> bool:
    return inspect.iscoroutinefunction(func) or inspect.isasyncgenfunction(func)


def validate_spider_hooks(cls: type[_SpiderBase]) -> None:
    """Reject hook overrides that do not match the class's declared syntax."""

    syntax = cls.syntax
    for name in HOOK_NAMES:
        raw = getattr(cls, name, None)
        if raw is None:
            continue
        func = _hook_function(raw)
        if not callable(func):
            raise TypeError(f"{cls.__qualname__}.{name} must be callable")
        is_async = _is_async_hook(func)
        if syntax == "async" and not is_async:
            raise TypeError(
                f"{cls.__qualname__}.{name} must be an async def or async "
                "generator when subclassing Spider; subclass SyncSpider for "
                "blocking hooks"
            )
        if syntax == "sync" and is_async:
            raise TypeError(
                f"{cls.__qualname__}.{name} must be a plain def or generator "
                "when subclassing SyncSpider; subclass Spider for async hooks"
            )


class _SpiderBase:
    """Shared spider state; subclasses pick the syntax via the base class."""

    syntax: ClassVar[SpiderSyntax] = "async"
    name: str = ""
    start_urls: tuple[str, ...] = ()
    custom_settings: Settings | Mapping[str, Any] = {}
    settings: Settings

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if "syntax" in cls.__dict__ and _SpiderBase not in cls.__bases__:
            raise TypeError(
                f"{cls.__qualname__} must not set syntax; subclass Spider "
                "(async) or SyncSpider (sync) to choose a syntax"
            )
        validate_spider_hooks(cls)

    def __init__(self, **spider_args: Any) -> None:
        """Accept per-run parameters, mirroring Scrapy's spider arguments.

        ``CrawlerEngine(..., spider_args={...})`` forwards the mapping here;
        each entry becomes an instance attribute, so ``CrawlerEngine(
        MySpider, spider_args={"start_urls": urls})`` overrides the class
        attribute for this run only.
        """

        self.__dict__.update(spider_args)
        if not getattr(self, "name", ""):
            self.name = type(self).__name__

    @property
    def logger(self) -> SpiderLoggerAdapter:
        name = self.name or type(self).__name__
        return SpiderLoggerAdapter(
            logging.getLogger(f"pcrawl.spider.{name}"),
            {"spider": name},
        )

    def _default_tasks(self) -> Iterator[Task]:
        for url in self.start_urls:
            yield Task(payload={"url": url})

    def _default_requests(self, task: Task) -> Iterator[Request | Item]:
        url_value = task.payload.get("url")
        if not url_value:
            raise ConfigError(
                "the default start_requests expects task.payload['url']; "
                "override start_requests(task, ctx) for custom task payloads"
            )
        yield Request(url=str(url_value), callback=self.parse)

    def parse(self, response: Response, ctx: Any = None) -> Any:
        """Parse a response; override in a subclass."""

        raise NotImplementedError


class Spider(_SpiderBase):
    """Async-syntax spider.

    Every hook is an ``async def`` or an async generator. The execution mode
    is chosen at run time with ``CrawlerEngine(..., mode=...)``; the same
    spider class runs unchanged in ``inline``, ``thread`` and ``process``.
    """

    syntax = "async"

    async def start_tasks(self, ctx: SpiderContext | None = None) -> AsyncIterator[Any]:
        """Yield initial durable ``Task`` objects for the engine queue.

        The base implementation turns each ``start_urls`` entry into a
        ``Task(payload={"url": url})``. Override this method to read tasks from
        a database, file, API, or any other source. Yield ``Task`` objects
        only; HTTP work belongs in ``start_requests(task, ctx)``.

        This hook runs once in the parent process on a seed context whose
        ``session`` and ``downloader`` are ``None``: it cannot use a logged-in
        browser session. Task discovery that needs a session belongs in
        ``start_requests(task, ctx)``, which runs inside a worker session.
        """

        for task in self._default_tasks():
            yield task

    async def start_requests(
        self,
        task: Task,
        ctx: SpiderContext | None = None,
    ) -> AsyncIterator[Any]:
        """Build requests from a durable ``Task``.

        The base implementation understands tasks produced by the base
        ``start_tasks``: ``task.payload["url"]`` becomes a ``Request`` with
        ``self.parse`` as the callback. Override this method for custom task
        payloads, or yield ``Item`` objects directly when no HTTP work is
        needed.
        """

        for result in self._default_requests(task):
            yield result

    async def parse(self, response: Response, ctx: SpiderContext | None = None) -> Any:
        """Parse a response; override in a subclass."""

        return None

    async def open_spider(self) -> Any:
        """Run once before workers start.

        Called after resources are ready and before ``start_tasks``. Both
        ``thread`` and ``process`` modes run this once on the parent instance;
        every worker creates its own Spider and uses ``open_session`` for
        worker-local setup.
        """

        return None

    async def close_spider(self, reason: str) -> Any:
        """Run once after workers stop.

        ``reason`` is ``"finished"`` on normal completion, ``"error"`` when
        the run raises, or the value from a raised :class:`CloseSpider`.
        Called before the queue and purser are closed.
        """

        return None

    async def open_session(self, ctx: SpiderContext) -> Any:
        """Create browser/account state here.

        Acquire resources with the native purser API and store the leases on
        the session::

            async def open_session(self, ctx):
                pool = await ctx.purser.pool("accounts")
                ctx.session.leases["accounts"] = await pool.acquire(
                    AcquireRequest(consumer=ctx.worker_id, timeout=30.0)
                )

        Purser exhaustion (``PoolExhausted`` / ``PoolEmpty`` / ``QuotaExceeded``)
        is retried by the runtime; a lost lease (``LeaseLost`` family) recycles
        the session. Call ``await ctx.invalidate(outcome)`` when the resource
        is unusable but no exception was raised.
        """

        return None

    async def close_session(self, ctx: SpiderContext, reason: str) -> Any:
        """Tear down browser/account state created in ``open_session``.

        The session's cookies live on ``ctx.session.cookies`` and are dropped
        with the session; persisting them across sessions is up to the spider.
        """

        return None

    async def session_routes(self, ctx: SpiderContext) -> set[str] | None:
        """Routes this session can serve; ``None`` or an empty set means any.

        Called once per session after ``open_session`` and before the first
        claim; re-evaluated whenever the session is rebuilt. Returned strings
        are compared exactly with ``Task.route`` / ``Request.route`` (both
        default to ``""``), so a restricted session never claims unrouted
        entries. ``start_requests`` does not inherit ``task.route`` for new
        ``Request`` objects; ``Response.follow`` does.
        """

        return None

    async def start_resources(self, *, mode: ExecutionMode) -> Any:
        """Construct the purser instance the run should use.

        Return a purser facade selected by ``mode`` and ``None`` when the
        spider needs no resources. The engine validates the facade against the
        (syntax, mode) matrix, starts it and closes it after the run::

            async def start_resources(self, *, mode):
                ps = (
                    Purser()
                    if mode == "inline"
                    else ProcessPurser()
                )
                await ps.register_adapter(AccountAdapter())
                accounts = await ps.create_pool(
                    "accounts", "account", acquire_mode="lease"
                )
                await accounts.upsert([{"id": "a1", "username": "u1"}])
                return ps
        """

        return None

    async def on_task_error(
        self, task: Task, exc: BaseException, ctx: SpiderContext
    ) -> Any:
        """Called for every task failure, before the retry/drop decision."""

        return None

    async def on_task_dropped(
        self, task: Task, exc: BaseException, ctx: SpiderContext
    ) -> Any:
        """Called once when a task is dropped after exhausting its retries."""

        return None

    async def on_request_dropped(
        self,
        request: Request,
        failure: Any,
        ctx: SpiderContext,
    ) -> Any:
        """Called once when a request is dropped or its result is discarded.

        ``failure`` is a :class:`pcrawl.RequestFailure`; use it to persist
        dead URLs, clean session state or raise alerts.
        """

        return None


class SyncSpider(_SpiderBase):
    """Blocking-syntax spider.

    Every hook is a plain ``def`` or a synchronous generator. Blocking hooks
    run off the event loop in ``inline`` mode and directly on the worker
    thread/process otherwise.
    """

    syntax = "sync"

    def start_tasks(self, ctx: SyncSpiderContext | None = None) -> Iterator[Any]:
        """Yield initial durable ``Task`` objects for the engine queue.

        The base implementation turns each ``start_urls`` entry into a
        ``Task(payload={"url": url})``. Override this method to read tasks from
        a database, file, API, or any other source.
        """

        yield from self._default_tasks()

    def start_requests(
        self,
        task: Task,
        ctx: SyncSpiderContext | None = None,
    ) -> Iterator[Any]:
        """Build requests from a durable ``Task``.

        The base implementation understands tasks produced by the base
        ``start_tasks``. Override this method for custom task payloads, or
        yield ``Item`` objects directly when no HTTP work is needed.
        """

        yield from self._default_requests(task)

    def parse(self, response: Response, ctx: SyncSpiderContext | None = None) -> Any:
        """Parse a response; override in a subclass."""

        return None

    def open_spider(self) -> Any:
        """Run once before workers start."""

        return None

    def close_spider(self, reason: str) -> Any:
        """Run once after workers stop."""

        return None

    def open_session(self, ctx: SyncSpiderContext) -> Any:
        """Create browser/account state here.

        The purser handle is blocking: call ``pool.acquire(...)`` directly,
        without ``await``.
        """

        return None

    def close_session(self, ctx: SyncSpiderContext, reason: str) -> Any:
        """Tear down browser/account state created in ``open_session``."""

        return None

    def session_routes(self, ctx: SyncSpiderContext) -> set[str] | None:
        """Routes this session can serve; ``None`` or an empty set means any."""

        return None

    def start_resources(self, *, mode: ExecutionMode) -> Any:
        """Construct the blocking purser instance the run should use.

        Return a blocking facade selected by ``mode`` and ``None`` when the
        spider needs no resources.
        """

        return None

    def on_task_error(
        self, task: Task, exc: BaseException, ctx: SyncSpiderContext
    ) -> Any:
        """Called for every task failure, before the retry/drop decision."""

        return None

    def on_task_dropped(
        self, task: Task, exc: BaseException, ctx: SyncSpiderContext
    ) -> Any:
        """Called once when a task is dropped after exhausting its retries."""

        return None

    def on_request_dropped(
        self,
        request: Request,
        failure: Any,
        ctx: SyncSpiderContext,
    ) -> Any:
        """Called once when a request is dropped or its result is discarded."""

        return None


SpiderClass = type[Spider] | type[SyncSpider]
SpiderInstance = Spider | SyncSpider
