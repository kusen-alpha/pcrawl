from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from .http import Request, Response


@runtime_checkable
class Downloader(Protocol):
    """Structural type for a ``DOWNLOADER`` replacement.

    ``fetch`` turns a request into a response; ``close`` releases clients.
    The runtime assigns ``cookies`` with the active session's CookieJar before
    each session, so a replacement should accept that attribute.
    """

    cookies: Any

    async def fetch(self, request: Request) -> Response: ...

    async def close(self) -> None: ...


@runtime_checkable
class DownloaderMiddleware(Protocol):
    """Structural type for downloader middleware.

    Every hook is optional at runtime; implementations may define any subset of
    ``open``, ``close``, ``process_request``, ``process_response`` and
    ``process_exception``. ``make(middleware_class, *args, **kwargs)`` is
    optional and replaces direct construction.
    """

    def process_request(self, request: Request, spider: Any, ctx: Any) -> Any: ...

    def process_response(
        self,
        request: Request,
        response: Response,
        spider: Any,
        ctx: Any,
    ) -> Any: ...


@runtime_checkable
class SpiderMiddleware(Protocol):
    """Structural type for spider middleware (``process_task``/``process_item``)."""

    def process_task(self, task: Any, spider: Any, ctx: Any) -> Any: ...

    def process_item(self, item: Any, spider: Any, ctx: Any) -> Any: ...


@runtime_checkable
class ItemPipeline(Protocol):
    """Structural type for an item pipeline."""

    def process_item(self, item: Any, spider: Any, ctx: Any) -> Any: ...


@runtime_checkable
class StatsExporter(Protocol):
    """Receives a stats snapshot every ``STATS_INTERVAL`` seconds.

    ``export`` may be sync or async; exceptions are logged and do not stop
    the crawl. Components listed in ``STATS_EXPORTERS`` are built like other
    components, so a class may define ``from_settings(settings)``.
    """

    def export(self, stats: dict[str, Any]) -> Any: ...
