"""pcrawl: a small Scrapy-inspired crawler runtime with purser leases.

The public surface is intentionally small. A spider subclasses :class:`Spider`
and is executed by :class:`CrawlerEngine`; browser, account and proxy objects
remain user-owned inside ``open_session``/``close_session``.
"""

from .engine import CrawlerEngine
from .exceptions import (
    CloseSpider,
    ConfigError,
    IgnoreRequest,
    PcrawlError,
    QueueError,
    ResourceError,
    ResourceInvalid,
    ResourceUnavailable,
    UsageError,
    WorkerError,
)
from .http import Request, RequestFailure, Response
from .item import Item
from .log import SpiderLoggerAdapter, configure_logging, log_stats
from .logformatter import LogFormatter
from .outcomes import ResourceOutcome
from .protocols import DownloaderMiddleware, ItemPipeline, SpiderMiddleware
from .queue import (
    MemoryRequestQueue,
    MemoryTaskQueue,
    RedisRequestQueue,
    RedisTaskQueue,
    RequestQueue,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    TaskQueue,
)
from .resources import (
    LeaseHandle,
    ManagedPool,
    PurserRuntime,
    RemotePool,
    WorkerSession,
)
from .settings import Settings
from .signals import (
    ITEM_SCRAPED,
    REQUEST_FAILED,
    REQUEST_RECEIVED,
    REQUEST_SUCCEEDED,
    SESSION_CLOSED,
    SESSION_OPENED,
    SPIDER_CLOSED,
    SPIDER_OPENED,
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
    ResourceContext,
    Spider,
    SpiderContext,
)
from .stats import Stats
from .task import Task

__version__ = "0.2.0"

__all__ = [
    "ITEM_SCRAPED",
    "REQUEST_FAILED",
    "REQUEST_RECEIVED",
    "REQUEST_SUCCEEDED",
    "SESSION_CLOSED",
    "SESSION_OPENED",
    "SPIDER_CLOSED",
    "SPIDER_OPENED",
    "TASK_FAILED",
    "TASK_RECEIVED",
    "TASK_SUCCEEDED",
    "WORKER_STARTED",
    "WORKER_STOPPED",
    "AsyncSpider",
    "CloseSpider",
    "ConfigError",
    "CrawlerEngine",
    "DownloaderMiddleware",
    "IgnoreRequest",
    "Item",
    "ItemPipeline",
    "LeaseHandle",
    "LogFormatter",
    "ManagedPool",
    "MemoryRequestQueue",
    "MemoryTaskQueue",
    "MultiProcessSpider",
    "MultiThreadSpider",
    "PcrawlError",
    "PurserRuntime",
    "QueueError",
    "RedisRequestQueue",
    "RedisTaskQueue",
    "RemotePool",
    "Request",
    "RequestFailure",
    "RequestQueue",
    "ResourceContext",
    "ResourceError",
    "ResourceInvalid",
    "ResourceOutcome",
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
    "Task",
    "TaskQueue",
    "UsageError",
    "WorkerError",
    "WorkerSession",
    "configure_logging",
    "log_stats",
]
