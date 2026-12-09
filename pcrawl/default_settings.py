"""Default values for every setting used by pcrawl.

Settings are uppercase here so project modules, ``Spider.custom_settings`` and
``-s`` overrides read the same names. ``pcrawl.settings.Settings`` uses these
constants as its dataclass defaults.
"""

from __future__ import annotations

NAME = "pcrawl"
WORKERS = 1
IDLE_TIMEOUT = 2.0
KEEP_ALIVE = False

QUEUE_BACKEND = "memory"
QUEUE_ORDER = "fifo"
REDIS_URL = "redis://localhost:6379/0"
REDIS_KEY = "pcrawl"
VISIBILITY_TIMEOUT = 300.0
CLAIM_POLL_INTERVAL = 0.2

TASK_MAX_RETRIES = 3
TASK_RETRY_DELAY = 1.0
TASK_SEED_HIGH_WATERMARK = 1000
REQUEST_MAX_RETRIES = 2
REQUEST_RETRY_DELAY = 1.0
REQUEST_RETRY_HTTP_CODES = (429, 500, 502, 503, 504)
REQUEST_RETRY_PRIORITY_ADJUST = -1
REQUEST_RETRY_MAX_DELAY = 60.0
REQUEST_DEDUP_TTL = 0.0
DOWNLOAD_TIMEOUT = 30.0
DOWNLOAD_DELAY = 0.0
RANDOMIZE_DOWNLOAD_DELAY = False
CONCURRENT_REQUESTS_PER_DOMAIN = 0
AUTOTHROTTLE_ENABLED = False
AUTOTHROTTLE_START_DELAY = 1.0
AUTOTHROTTLE_MAX_DELAY = 60.0
CALLBACK_EXCEPTIONS_FATAL = False
USER_AGENT = "pcrawl/0.2"
TRUST_ENV = False
SHUTDOWN_TIMEOUT = 30.0
WORKER_RESTART_LIMIT = 0

FEED_OUTPUT: str | None = None
FEED_FORMAT: str | None = None
FEED_APPEND = False
FEED_ENCODING = "utf-8"
FEED_TEMP_DIR: str | None = None

DOWNLOADER_MIDDLEWARES: tuple = ()
SPIDER_MIDDLEWARES: tuple = ()
ITEM_PIPELINES: tuple = ()
SPIDER_MODULES: tuple = ()
NEWSPIDER_MODULE: str | None = None

PURSER_MODE = "auto"
PURSER_STORAGE = "memory"
PURSER_COORDINATION = "memory"
PURSER_SQLITE_PATH: str | None = None
PURSER_REDIS_URL: str | None = None
PURSER_START_METHOD = "spawn"
RESOURCE_WAIT_TIMEOUT = 30.0
LEASE_TTL = 60.0

MP_START_METHOD = "spawn"
PROCESS_STATS_INTERVAL = 2.0

LOG_ENABLED = True
LOG_FILE: str | None = None
LOG_FILE_APPEND = True
LOG_FORMAT = "%(asctime)s [%(name)s] %(levelname)s: %(message)s"
LOG_DATEFORMAT = "%Y-%m-%d %H:%M:%S"
LOG_ENCODING = "utf-8"
LOG_LEVEL = "INFO"
LOG_LEVELS: dict[str, str | int] = {}
LOG_SHORT_NAMES = False
LOG_STDOUT = False
LOG_INSTALL_ROOT_HANDLER = True
LOG_FORMATTER = "pcrawl.logformatter:LogFormatter"

STATS_INTERVAL = 0.0
