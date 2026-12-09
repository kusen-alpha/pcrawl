from __future__ import annotations

import asyncio
import random
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from .http import Request, Response
from .settings import Settings


@dataclass
class _DomainState:
    next_at: float = 0.0
    delay: float = 0.0
    semaphore: asyncio.Semaphore | None = field(default=None, repr=False)


class DomainThrottle:
    """Per-domain concurrency cap and delay, with optional adaptive backoff."""

    def __init__(self, settings: Settings) -> None:
        self.base_delay = max(0.0, float(settings.download_delay))
        self.limit = int(settings.concurrent_requests_per_domain)
        self.randomize = bool(settings.randomize_download_delay)
        self.autothrottle = bool(settings.autothrottle_enabled)
        self.start_delay = max(0.0, float(settings.autothrottle_start_delay))
        self.max_delay = max(self.start_delay, float(settings.autothrottle_max_delay))
        self.retry_codes = {int(code) for code in settings.request_retry_http_codes}
        self._states: dict[str, _DomainState] = {}

    def _state(self, host: str) -> _DomainState:
        state = self._states.get(host)
        if state is None:
            state = _DomainState(delay=self.start_delay)
            if self.limit > 0:
                state.semaphore = asyncio.Semaphore(self.limit)
            self._states[host] = state
        return state

    def _delay(self) -> float:
        delay = self.base_delay
        if self.randomize and delay > 0:
            delay *= random.uniform(0.5, 1.5)
        return delay

    @asynccontextmanager
    async def slot(self, host: str):
        state = self._state(host)
        if state.semaphore is not None:
            await state.semaphore.acquire()
        try:
            while True:
                now = asyncio.get_running_loop().time()
                wait = state.next_at - now
                if wait <= 0:
                    delay = max(self._delay(), state.delay if self.autothrottle else 0.0)
                    state.next_at = now + delay
                    break
                await asyncio.sleep(wait)
            yield state
        finally:
            if state.semaphore is not None:
                state.semaphore.release()

    def record(self, state: _DomainState, status: int | None) -> None:
        if not self.autothrottle:
            return
        failed = status is None or status in self.retry_codes or status >= 500
        if failed:
            state.delay = min(self.max_delay, max(self.start_delay, state.delay * 2))
        else:
            state.delay = max(self.start_delay, state.delay * 0.9)


class HttpDownloader:
    """Async HTTP downloader backed by httpx.

    It has no knowledge of proxies, accounts or browsers. Request-scoped
    resources are exposed through ``request.meta`` by ``Spider.bind_resource``
    and can be applied by a downloader middleware or a custom downloader.
    """

    def __init__(self, settings: Settings, throttle: DomainThrottle | None = None) -> None:
        import httpx

        self.settings = settings
        self.throttle = throttle or DomainThrottle(settings)
        self._client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(settings.download_timeout),
            headers={"User-Agent": settings.user_agent},
            trust_env=settings.trust_env,
        )

    @staticmethod
    def _host(url: str) -> str:
        return urlsplit(url).netloc.lower()

    async def fetch(self, request: Request) -> Response:
        headers = dict(request.headers)
        body = request.body
        host = self._host(request.url)
        async with self.throttle.slot(host) as state:
            try:
                response = await self._client.request(
                    request.method,
                    request.url,
                    headers=headers or None,
                    content=body if body is not None else None,
                    timeout=request.meta.get("timeout", self.settings.download_timeout),
                )
            except BaseException:
                self.throttle.record(state, None)
                raise
            self.throttle.record(state, response.status_code)
        return Response(
            url=str(response.url),
            status=response.status_code,
            headers={key: value for key, value in response.headers.items()},
            body=response.content,
            request=request,
            meta=dict(request.meta),
            encoding=response.encoding,
        )

    async def close(self) -> None:
        await self._client.aclose()
