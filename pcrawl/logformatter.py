from __future__ import annotations

import logging
from typing import Any, cast

from .utils import load_object

CRAWLEDMSG = "Crawled (%(status)s) %(request)s (referer: %(referer)s)"
DROPPEDMSG = "Dropped %(request)s: %(exception)s"


def _referer(request: Any) -> str:
    return str(request.meta.get("referer", "-"))


class LogFormatter:
    """Build log records for crawl events.

    Every method returns ``{"level", "msg", "args"}`` for ``logger.log`` via
    :func:`pcrawl.log.logformatter_adapter`. Return ``None`` to skip logging.
    """

    def crawled(self, request: Any, response: Any, spider: Any) -> dict[str, Any] | None:
        return {
            "level": logging.DEBUG,
            "msg": CRAWLEDMSG,
            "args": {
                "status": response.status,
                "request": request.url,
                "referer": _referer(request),
            },
        }

    def dropped(
        self,
        request: Any,
        exception: BaseException | None,
        response: Any,
        spider: Any,
    ) -> dict[str, Any] | None:
        reason: str | BaseException
        if exception is not None:
            reason = exception
        elif response is not None:
            reason = f"HTTP {response.status}"
        else:
            reason = "-"
        return {
            "level": logging.WARNING,
            "msg": DROPPEDMSG,
            "args": {"request": request.url, "exception": reason},
        }


def build_logformatter(settings: Any) -> LogFormatter:
    path = settings.get("LOG_FORMATTER") or "pcrawl.logformatter:LogFormatter"
    factory = load_object(path) if isinstance(path, str) else path
    return cast(LogFormatter, factory())
