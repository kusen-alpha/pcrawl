from __future__ import annotations


class PcrawlError(Exception):
    """Base error for pcrawl."""


class ConfigError(PcrawlError):
    """Invalid settings or a mode combination the runtime cannot support."""


class SyntaxMismatch(ConfigError):
    """A callable does not match the spider's declared syntax.

    Raised wherever author code is invoked: hooks, callbacks, errbacks,
    middleware, pipelines, stats exporters and signal handlers. This error is
    always fatal; runtime paths that normally isolate user exceptions re-raise
    it instead of retrying or logging.
    """


class UsageError(PcrawlError):
    """Command line invocation problem reported without a traceback."""


class QueueError(PcrawlError):
    """Task queue operation failed."""


class WorkerError(PcrawlError):
    """A worker process or thread stopped with an unexpected failure."""


class ResourceUnavailable(PcrawlError):
    """The crawl ended while work was still queued.

    Typically raised when workers exhausted their session-open retries (no
    available resources) and the queue still held unfinished items. Raised
    instead of reporting ``finished`` with a backlog.
    """


class IgnoreRequest(PcrawlError):
    """Raised by a middleware or callback to skip a request."""


class CloseSpider(PcrawlError):
    """Request a graceful shutdown from a spider hook or callback.

    ``reason`` is forwarded to ``Spider.close_spider``. The runtime drops the
    task/request that raised it instead of retrying it.
    """

    def __init__(self, reason: str = "cancelled") -> None:
        self.reason = reason
        super().__init__(reason)
