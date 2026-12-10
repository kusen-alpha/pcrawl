"""Per-domain throttling shared by every worker of a crawl.

The coordinator always lives in the parent process:

* inline/async workers share one :class:`InLoopThrottle` on the engine loop;
* thread workers call into that same object through
  :class:`ThreadThrottleProxy`;
* process workers share ``multiprocessing.Manager`` state through
  :class:`ProcessThrottle`.

The downloader only depends on the ``slot(host)`` context manager and
``record(token, status)``; each implementation provides those.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from .settings import Settings


@dataclass
class _DomainState:
    next_at: float = 0.0
    delay: float = 0.0
    semaphore: asyncio.Semaphore | None = field(default=None, repr=False)


@dataclass
class _Token:
    host: str
    state: _DomainState


class InLoopThrottle:
    """Per-domain delay, concurrency cap and adaptive backoff on one event loop."""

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

    async def _enter(self, host: str) -> _Token:
        state = self._state(host)
        if state.semaphore is not None:
            await state.semaphore.acquire()
        try:
            while True:
                now = asyncio.get_running_loop().time()
                wait = state.next_at - now
                if wait <= 0:
                    delay = max(
                        self._delay(),
                        state.delay if self.autothrottle else 0.0,
                    )
                    state.next_at = now + delay
                    return _Token(host, state)
                await asyncio.sleep(wait)
        except BaseException:
            if state.semaphore is not None:
                state.semaphore.release()
            raise

    async def _exit(self, token: _Token) -> None:
        if token.state.semaphore is not None:
            token.state.semaphore.release()

    @asynccontextmanager
    async def slot(self, host: str) -> AsyncIterator[Any]:
        token = await self._enter(host)
        try:
            yield token
        finally:
            await self._exit(token)

    async def record(self, token: _Token, status: int | None) -> None:
        if not self.autothrottle:
            return
        failed = status is None or status in self.retry_codes or status >= 500
        if failed:
            token.state.delay = min(
                self.max_delay,
                max(self.start_delay, token.state.delay * 2),
            )
        else:
            token.state.delay = max(self.start_delay, token.state.delay * 0.9)


class ThreadThrottleProxy:
    """Hands a worker thread's throttle calls to the engine loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop, target: InLoopThrottle) -> None:
        self._loop = loop
        self._target = target

    async def _call(self, coro: Any) -> Any:
        return await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(coro, self._loop)
        )

    def slot(self, host: str) -> _ProxySlot:
        return _ProxySlot(self, host)

    async def record(self, token: _Token, status: int | None) -> None:
        await self._call(self._target.record(token, status))


class _ProxySlot:
    def __init__(self, proxy: ThreadThrottleProxy, host: str) -> None:
        self._proxy = proxy
        self._host = host
        self._token: _Token | None = None

    async def __aenter__(self) -> _Token:
        self._token = await self._proxy._call(self._proxy._target._enter(self._host))
        return self._token

    async def __aexit__(self, *exc_info: Any) -> None:
        token, self._token = self._token, None
        if token is not None:
            await self._proxy._call(self._proxy._target._exit(token))


@dataclass
class _ProcessToken:
    host: str
    token_id: str


class ProcessThrottle:
    """Per-domain throttle backed by ``Manager`` dicts, shared by processes.

    Active slots carry an expiry so a crashed worker cannot hold a domain's
    concurrency slot forever.
    """

    def __init__(
        self,
        states: Any,
        active: Any,
        lock: Any,
        settings: Settings,
    ) -> None:
        self._states = states
        self._active = active
        self._lock = lock
        self.base_delay = max(0.0, float(settings.download_delay))
        self.limit = int(settings.concurrent_requests_per_domain)
        self.randomize = bool(settings.randomize_download_delay)
        self.autothrottle = bool(settings.autothrottle_enabled)
        self.start_delay = max(0.0, float(settings.autothrottle_start_delay))
        self.max_delay = max(self.start_delay, float(settings.autothrottle_max_delay))
        self.retry_codes = {int(code) for code in settings.request_retry_http_codes}
        self._lease = max(60.0, float(settings.download_timeout) * 2)
        self._poll = 0.02

    def _delay(self) -> float:
        delay = self.base_delay
        if self.randomize and delay > 0:
            delay *= random.uniform(0.5, 1.5)
        return delay

    def _try_enter(self, host: str) -> _ProcessToken | None:
        now = time.time()
        with self._lock:
            bucket = dict(self._active.get(host) or {})
            for token_id, expires in list(bucket.items()):
                if expires <= now:
                    bucket.pop(token_id, None)
            state = dict(self._states.get(host) or {})
            if not state:
                state = {"next_at": 0.0, "delay": self.start_delay}
            if self.limit > 0 and len(bucket) >= self.limit:
                self._active[host] = bucket
                return None
            if now < float(state.get("next_at") or 0.0):
                self._active[host] = bucket
                return None
            token_id = uuid.uuid4().hex
            delay = max(
                self._delay(),
                float(state.get("delay") or 0.0) if self.autothrottle else 0.0,
            )
            state["next_at"] = now + delay
            bucket[token_id] = now + self._lease
            self._states[host] = state
            self._active[host] = bucket
            return _ProcessToken(host, token_id)

    @asynccontextmanager
    async def slot(self, host: str) -> AsyncIterator[Any]:
        while True:
            token = self._try_enter(host)
            if token is not None:
                break
            await asyncio.sleep(self._poll)
        try:
            yield token
        finally:
            with self._lock:
                bucket = dict(self._active.get(host) or {})
                bucket.pop(token.token_id, None)
                self._active[host] = bucket

    async def record(self, token: _ProcessToken, status: int | None) -> None:
        if not self.autothrottle:
            return
        failed = status is None or status in self.retry_codes or status >= 500
        with self._lock:
            state = dict(self._states.get(token.host) or {})
            delay = float(state.get("delay") or self.start_delay)
            if failed:
                delay = min(self.max_delay, max(self.start_delay, delay * 2))
            else:
                delay = max(self.start_delay, delay * 0.9)
            state["delay"] = delay
            self._states[token.host] = state


def process_throttle_config(manager: Any) -> dict[str, Any]:
    return {
        "states": manager.dict(),
        "active": manager.dict(),
        "lock": manager.Lock(),
    }


def process_throttle_from_config(config: dict[str, Any], settings: Settings) -> ProcessThrottle:
    return ProcessThrottle(
        config["states"],
        config["active"],
        config["lock"],
        settings,
    )
