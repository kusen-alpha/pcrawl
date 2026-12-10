from __future__ import annotations

import logging
import time
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

from .http import Request

logger = logging.getLogger("pcrawl.robots")

_BYPASS_META = "robotstxt_bypass"


class RobotsPolicy:
    """``robots.txt`` cache and checks for one worker.

    Robots URLs go through the same downloader (and therefore the shared
    throttle and cookie jar). A missing or unreadable file allows crawling.
    """

    def __init__(self, settings: object, downloader: object) -> None:
        self._settings = settings
        self._downloader = downloader
        self._ttl = float(getattr(settings, "robotstxt_cache_ttl", 0.0))
        self._user_agent = str(getattr(settings, "user_agent", ""))
        self._cache: dict[str, tuple[float, RobotFileParser | None]] = {}

    async def allowed(self, url: str) -> bool:
        parts = urlsplit(url)
        if not parts.scheme or not parts.netloc:
            return True
        origin = f"{parts.scheme}://{parts.netloc}"
        parser = await self._parser(origin)
        if parser is None:
            return True
        return parser.can_fetch(self._user_agent, url)

    async def _parser(self, origin: str) -> RobotFileParser | None:
        now = time.monotonic()
        cached = self._cache.get(origin)
        if cached is not None and now - cached[0] < self._ttl:
            return cached[1]
        parser = await self._fetch(origin)
        self._cache[origin] = (now, parser)
        return parser

    async def _fetch(self, origin: str) -> RobotFileParser | None:
        request = Request(url=f"{origin}/robots.txt", meta={_BYPASS_META: True})
        try:
            response = await self._downloader.fetch(request)  # type: ignore[attr-defined]
        except Exception as exc:
            logger.info("robots.txt unavailable for %s: %s", origin, exc)
            return None
        if not response.ok:
            return None
        body = response.body.decode(response.encoding or "utf-8", errors="replace")
        parser = RobotFileParser()
        parser.parse(body.splitlines())
        return parser


def bypasses_robots(request: Request) -> bool:
    return bool(request.meta.get(_BYPASS_META))
