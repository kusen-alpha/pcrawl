"""pcrawl: a small Scrapy-inspired crawler runtime with purser leases.

The public surface is intentionally small. A spider subclasses :class:`Spider`
and is executed by :class:`CrawlerEngine`; browser, account and proxy objects
remain user-owned inside ``open_session``/``close_session``. Resource pools are
standard purser objects created by ``start_resources``.
"""

from .engine import CrawlerEngine
from .exceptions import (
    CloseSpider,
    ConfigError,
    IgnoreRequest,
    PcrawlError,
    QueueError,
    ResourceUnavailable,
    UsageError,
    WorkerError,
)
from .http import Request, RequestFailure, Response
from .item import Item
from .log import SpiderLoggerAdapter, configure_logging, log_stats
from .logformatter import LogFormatter
from .protocols import (
    Downloader,
    DownloaderMiddleware,
    ItemPipeline,
    SpiderMiddleware,
    StatsExporter,
)
from .queue import (
    MemoryRequestQueue,
    MemoryTaskQueue,
    RequestQueue,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    TaskQueue,
)
from .settings import Settings
from .signals import (
    ITEM_SCRAPED,
    REQUEST_DROPPED,
    REQUEST_FAILED,
    REQUEST_RECEIVED,
    REQUEST_SUCCEEDED,
    SESSION_CLOSED,
    SESSION_OPENED,
    SPIDER_CLOSED,
    SPIDER_OPENED,
    TASK_DROPPED,
    TASK_FAILED,
    TASK_RECEIVED,
    TASK_SUCCEEDED,
    WORKER_STARTED,
    WORKER_STOPPED,
    SignalManager,
)
from .spider import (
    AsyncSpider,
    MultiProcessSpider,
    MultiThreadSpider,
    Spider,
    SpiderContext,
)
from .stats import Stats
from .task import Task

__version__ = "0.4.0"

__all__ = [
    "ITEM_SCRAPED",
    "REQUEST_DROPPED",
    "REQUEST_FAILED",
    "REQUEST_RECEIVED",
    "REQUEST_SUCCEEDED",
    "SESSION_CLOSED",
    "SESSION_OPENED",
    "SPIDER_CLOSED",
    "SPIDER_OPENED",
    "TASK_DROPPED",
    "TASK_FAILED",
    "TASK_RECEIVED",
    "TASK_SUCCEEDED",
    "WORKER_STARTED",
    "WORKER_STOPPED",
    "AsyncSpider",
    "CloseSpider",
    "ConfigError",
    "CrawlerEngine",
    "Downloader",
    "DownloaderMiddleware",
    "IgnoreRequest",
    "Item",
    "ItemPipeline",
    "LogFormatter",
    "MemoryRequestQueue",
    "MemoryTaskQueue",
    "MultiProcessSpider",
    "MultiThreadSpider",
    "PcrawlError",
    "QueueError",
    "Request",
    "RequestFailure",
    "RequestQueue",
    "ResourceUnavailable",
    "Response",
    "Settings",
    "SharedMemoryRequestQueue",
    "SharedMemoryTaskQueue",
    "SignalManager",
    "Spider",
    "SpiderContext",
    "SpiderLoggerAdapter",
    "SpiderMiddleware",
    "Stats",
    "StatsExporter",
    "Task",
    "TaskQueue",
    "UsageError",
    "WorkerError",
    "configure_logging",
    "log_stats",
]
