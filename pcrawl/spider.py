from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from .exceptions import ConfigError
from .http import Request, Response
from .item import Item
from .log import SpiderLoggerAdapter
from .session import WorkerSession
from .settings import Settings
from .task import Task

if TYPE_CHECKING:
    from purser import (
        EmbeddedPurser,
        ProcessPurser,
        SyncProcessPurser,
        UsageOutcome,
    )

    from .protocols import Downloader
    from .runtime import WorkerRuntime
    from .signals import SignalManager
    from .stats import Stats

ExecutionMode = Literal["inline", "async", "thread", "process"]


@dataclass
class SpiderContext:
    """Per-worker context passed to Spider hooks and callbacks."""

    spider: Spider
    settings: Settings
    session: WorkerSession | None
    purser: EmbeddedPurser | ProcessPurser | SyncProcessPurser | None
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

    async def invalidate(self, outcome: UsageOutcome | None = None) -> None:
        """Recycle the session once the current task/request finishes.

        Use this for account anomalies, manual bans or exhausted quotas. The
        in-flight work completes; the worker then closes the session, releases
        its leases and opens a fresh one.
        """

        await self._require_session(
            "ctx.invalidate requires a worker session"
        ).invalidate(outcome)


class Spider:
    """Base spider.

    The API follows Scrapy's shape (``start_requests`` / ``parse`` /
    ``Request`` / ``Response``) and adds a durable ``Task`` layer plus a
    resource-aware ``WorkerSession``. Browser objects, account objects and proxy
    objects are deliberately *not* defined here: a spider subclass owns them.

    The execution mode is defined by the Spider class itself and cannot be
    changed through ``Settings``. Subclass ``AsyncSpider``,
    ``MultiThreadSpider`` or ``MultiProcessSpider`` to select another mode.
    """

    execution_mode: ClassVar[ExecutionMode] = "inline"
    name: str = ""
    start_urls: tuple[str, ...] = ()
    custom_settings: Settings | Mapping[str, Any] = {}
    settings: Settings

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

    def start_tasks(self, ctx: SpiderContext | None = None) -> Iterator[Task]:
        """Yield initial durable ``Task`` objects for the engine queue.

        The base implementation turns each ``start_urls`` entry into a
        ``Task(payload={"url": url})``. Override this method to read tasks from
        a database, file, API, or any other source. Yield ``Task`` objects
        only; HTTP work belongs in ``start_requests(task, ctx)``.

        The seeding context has no session (``ctx.session is None``) but does
        expose ``ctx.purser`` for read-only checks.
        """

        for url in self.start_urls:
            yield Task(payload={"url": url})

    def start_requests(
        self,
        task: Task | None = None,
        ctx: SpiderContext | None = None,
    ) -> Iterator[Request | Item]:
        """Build requests from a durable ``Task``.

        The base implementation understands tasks produced by the base
        ``start_tasks``: ``task.payload["url"]`` becomes a ``Request`` with
        ``self.parse`` as the callback. Override this method for custom task
        payloads, or yield ``Item`` objects directly when no HTTP work is
        needed.

        A zero-argument override is treated as a seed hook and runs once on the
        parent Spider; bound callbacks it produces are rebound to whichever
        worker claims each request. The task-oriented forms run on the worker
        that claims the task.
        """

        if task is None:
            for seed in self.start_urls:
                yield Request(url=seed, callback=self.parse)
            return
        url_value = task.payload.get("url")
        if not url_value:
            raise ConfigError(
                "the default start_requests expects task.payload['url']; "
                "override start_requests(task, ctx) for custom task payloads"
            )
        yield Request(url=str(url_value), callback=self.parse)

    def parse(self, response: Response, ctx: SpiderContext | None = None) -> Any:
        """Parse a response; override in a subclass."""

        return None

    def open_spider(self) -> Any:
        """Run once before workers start.

        Called after resources are ready and before ``start_tasks``. Both
        ``thread`` and ``process`` modes run this once on the parent instance;
        every worker creates its own Spider and uses ``open_session`` for
        worker-local setup. Sync or async implementations are both supported.
        """

        return None

    def close_spider(self, reason: str) -> Any:
        """Run once after workers stop.

        ``reason`` is ``"finished"`` on normal completion, ``"error"`` when
        the run raises, or the value from a raised :class:`CloseSpider`.
        Called before the queue and purser are closed. Sync or async
        implementations are both supported.
        """

        return None

    def open_session(self, ctx: SpiderContext) -> Any:
        """Create browser/account state here.

        Acquire resources with the native purser API and store the leases on
        the session::

            async def open_session(self, ctx):
                pool = ctx.purser.pool("accounts")
                ctx.session.leases["accounts"] = await pool.acquire(
                    AcquireRequest(consumer=ctx.worker_id, timeout=30.0)
                )

        Purser exhaustion (``PoolExhausted`` / ``PoolEmpty`` / ``QuotaExceeded``)
        is retried by the runtime; a lost lease (``LeaseLost`` family) recycles
        the session. Call ``await ctx.invalidate(outcome)`` when the resource
        is unusable but no exception was raised.

        In ``thread`` / ``process`` modes each worker's own Spider instance
        runs this hook once per session.
        """

        return None

    def close_session(self, ctx: SpiderContext, reason: str) -> Any:
        """Tear down browser/account state created in ``open_session``.

        The session's cookies live on ``ctx.session.cookies`` and are dropped
        with the session; persisting them across sessions is up to the spider.
        """

        return None

    def session_routes(self, ctx: SpiderContext) -> set[str] | None:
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

        Build standard purser objects and return one of them; the engine
        validates it against the execution mode, starts it and closes it after
        the run::

            async def start_resources(self, *, mode):
                ps = (
                    EmbeddedPurser()
                    if mode in ("inline", "async")
                    else ProcessPurser()
                )
                ps.register_adapter(AccountAdapter())
                ps.create_pool("accounts", "account", acquire_mode="lease")
                await ps.pool("accounts").upsert([{"id": "a1", "username": "u1"}])
                return ps

        Return ``None`` when the spider needs no resources. ``embedded`` (the
        default purser) cannot serve ``thread`` / ``process`` workers; return
        ``ProcessPurser`` there.
        """

        return None

    def on_task_error(self, task: Task, exc: BaseException, ctx: SpiderContext) -> Any:
        """Called for every task failure, before the retry/drop decision."""

        return None

    def on_task_dropped(self, task: Task, exc: BaseException, ctx: SpiderContext) -> Any:
        """Called once when a task is dropped after exhausting its retries."""

        return None

    def on_request_dropped(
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


class AsyncSpider(Spider):
    """Async preset with coroutine-capable hooks and configurable workers."""

    execution_mode = "async"


class MultiThreadSpider(Spider):
    """Thread preset.

    Each thread worker creates its own Spider instance. Queues, stats and
    signals are shared, while Spider attributes remain worker-local across
    sessions and tasks. Use ``session.user`` for session-scoped state.
    """

    execution_mode = "thread"


class MultiProcessSpider(Spider):
    """Process preset; every child process creates its own Spider instance."""

    execution_mode = "process"
