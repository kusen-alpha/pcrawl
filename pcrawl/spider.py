from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar, Literal

from .exceptions import ConfigError
from .http import Request, Response
from .log import SpiderLoggerAdapter
from .resources import (
    LeaseHandle,
    ManagedPool,
    PurserRuntime,
    ResourceManager,
    WorkerSession,
)
from .settings import Settings
from .task import Task

ExecutionMode = Literal["inline", "async", "thread", "process"]


@dataclass
class ResourceContext:
    """Lightweight context available before resource pools are started."""

    spider: "Spider"
    settings: Settings
    mode: ExecutionMode


@dataclass
class SpiderContext:
    """Per-worker context passed to Spider callbacks."""

    spider: "Spider"
    settings: Settings
    session: WorkerSession
    resources: ResourceManager
    stats: Any
    signals: Any
    worker_id: str
    runtime: Any
    downloader: Any
    _request_leases: dict[str, LeaseHandle] = field(
        default_factory=dict,
        repr=False,
        compare=False,
    )
    _pools: dict[str, ManagedPool] = field(
        default_factory=dict,
        repr=False,
        compare=False,
    )

    def get_lease(self, name: str) -> LeaseHandle:
        """Return the live lease for ``name``.

        Request-scoped leases take precedence over session leases while a
        request is being processed; both stay usable in callbacks,
        middlewares and pipelines. ``ctx.get_pool(name).acquire()`` applies
        the same precedence and registers dynamic acquisitions on the
        session.
        """

        handle = self._request_leases.get(name)
        if handle is not None and not handle.released:
            return handle
        return self.session.get(name)

    def get_pool(self, name: str) -> ManagedPool:
        """Return the session-aware view of pool ``name``.

        The facade forwards stats, reads and admin calls to the underlying
        native pool or ``RemotePool``, while ``acquire``/``release``/
        ``renew``/``lease`` are registered with this context's session and
        request leases.
        """

        managed = self._pools.get(name)
        if managed is None:
            managed = ManagedPool(
                self.resources.pool(name),
                name=name,
                session=self.session,
                request_leases=self._request_leases,
            )
            self._pools[name] = managed
        return managed

    def invalidate(self, outcome: Any) -> None:
        """Mark the session's leases with ``outcome`` and recycle the session.

        The current task/request finishes, then the worker closes this session
        and opens a fresh one (new account/proxy). This is the non-raising
        counterpart of ``ResourceInvalid`` for account anomalies, manual bans
        or exhausted quotas; raise ``ResourceInvalid`` instead when the
        in-flight task must be retried immediately.
        """

        self.session.invalidate(outcome)

    def bind_request_lease(self, name: str, handle: LeaseHandle) -> None:
        self._request_leases[name] = handle

    def unbind_request_leases(self, names: Any) -> None:
        for name in names:
            self._request_leases.pop(name, None)

    @property
    def request_leases(self) -> dict[str, LeaseHandle]:
        return dict(self._request_leases)

    @property
    def user(self) -> dict[str, Any]:
        return self.session.user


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

    def __init__(self) -> None:
        if not getattr(self, "name", ""):
            self.name = type(self).__name__

    @property
    def logger(self) -> logging.LoggerAdapter:
        name = self.name or type(self).__name__
        return SpiderLoggerAdapter(
            logging.getLogger(f"pcrawl.spider.{name}"),
            {"spider": name},
        )

    def start_tasks(self, ctx: SpiderContext | None = None):
        """Yield initial durable ``Task`` objects for the engine queue.

        The base implementation turns each ``start_urls`` entry into a
        ``Task(payload={"url": url})``. Override this method to read tasks from
        a database, file, API, or any other source. Yield ``Task`` objects
        only; HTTP work belongs in ``start_requests(task, ctx)``.
        """

        for url in self.start_urls:
            yield Task(payload={"url": url})

    def start_requests(
        self,
        task: Task | None = None,
        ctx: SpiderContext | None = None,
    ):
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
            for url in self.start_urls:
                yield Request(url=url, callback=self.parse)
            return
        url = task.payload.get("url")
        if not url:
            raise ConfigError(
                "the default start_requests expects task.payload['url']; "
                "override start_requests(task, ctx) for custom task payloads"
            )
        yield Request(url=url, callback=self.parse)

    def parse(self, response: Response, ctx: SpiderContext | None = None):
        """Parse a response; override in a subclass."""

        return None

    def open_spider(self) -> None:
        """Run once before workers start.

        Called after resources are ready and before ``start_tasks``. Both
        ``thread`` and ``process`` modes run this once on the parent instance;
        every worker creates its own Spider and uses ``open_session`` for
        worker-local setup. Sync or async implementations are both supported.
        """

        return None

    def close_spider(self, reason: str) -> None:
        """Run once after workers stop.

        ``reason`` is ``"finished"`` on normal completion, ``"error"`` when
        the run raises, or the value from a raised :class:`CloseSpider`.
        Called before the queue and resources are closed. Sync or async
        implementations are both supported.
        """

        return None

    def open_session(self, session: WorkerSession, ctx: SpiderContext | None = None) -> None:
        """Create browser/account state here.

        Acquire session-scoped leases explicitly with
        ``await session.acquire(pool, AcquireRequest(...))`` or
        ``await ctx.get_pool(pool).acquire(...)`` (or keyword overrides); use
        ``session.lease(...)`` / ``ctx.get_pool(pool).lease(...)`` when the
        lease should be released before the session ends. Raise
        :class:`pcrawl.exceptions.ResourceInvalid` when the leased resource is
        unusable so the runtime can release it with the right outcome.

        In ``thread`` / ``process`` modes each worker's own Spider instance
        runs this hook once per session.
        """

        return None

    def close_session(
        self,
        session: WorkerSession,
        reason: str,
        ctx: SpiderContext | None = None,
    ) -> None:
        """Tear down browser/account state created in ``open_session``."""

        return None

    def session_routes(
        self,
        session: WorkerSession,
        ctx: SpiderContext | None = None,
    ) -> set[str] | None:
        """Routes this session can serve; ``None`` or an empty set means any.

        Called once per session after ``open_session`` and before the first
        claim; re-evaluated whenever the session is rebuilt. Returned strings
        are compared exactly with ``Task.route`` / ``Request.route`` (both
        default to ``""``), so a restricted session never claims unrouted
        entries. ``start_requests`` does not inherit ``task.route`` for new
        ``Request`` objects; ``Response.follow`` does.
        """

        return None

    def bind_resource(
        self,
        request: Request,
        name: str,
        handle: LeaseHandle,
        ctx: SpiderContext | None = None,
    ) -> None:
        """Expose a request-scoped lease to downloader middlewares.

        The default puts a JSON-safe snapshot under
        ``request.meta['pcrawl_resources']`` so it survives ``follow()`` and
        queue serialization. The live ``LeaseHandle`` (with ``resource``,
        ``raw``, ``mark_used`` and ``set_outcome``) stays available through
        ``ctx.get_lease(name)`` until the request callback finishes; override
        this to turn a proxy lease into ``request.proxies`` or any other
        client-specific shape.
        """

        request.meta.setdefault("pcrawl_resources", {})[name] = {
            "resource_id": handle.resource_id,
            "payload": handle.payload,
            "tags": sorted(handle.tags),
        }

    def start_resources(
        self,
        purser_runtime: PurserRuntime,
        ctx: ResourceContext | None = None,
    ) -> None:
        """Provision purser adapters, pools and initial records.

        ``purser_runtime`` exposes the same management methods as ``Purser``,
        so provisioning code reads exactly like native purser code::

            def start_resources(self, purser_runtime):
                purser_runtime.register_adapter(DeviceAdapter())
                pool = purser_runtime.create_pool(
                    "device", "device", config={"max_slots": 1}
                )
                await pool.upsert(
                    [DeviceResource(id="d1", serial="SN-1")],
                    import_validate="on_import",
                )

        Three things differ from native purser usage: the engine builds, starts
        and closes the backend (``EmbeddedPurser`` for inline/async,
        ``ProcessPurser`` for thread/process); leases are acquired through
        ``ctx.get_pool(name).acquire``, ``WorkerSession.acquire`` /
        ``WorkerSession.lease`` or ``Request.resources`` instead of the raw
        pool's ``acquire`` (``start_resources`` has no session context); and
        ``purser_runtime`` is pcrawl's selector, not a type shipped by purser.
        Do not return a value and do not create live ``Purser`` objects.
        """

        return None

    def on_task_error(self, task: Task, exc: BaseException, ctx: SpiderContext) -> None:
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
