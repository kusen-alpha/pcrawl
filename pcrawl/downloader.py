from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from .cookies import CookieJar
from .exceptions import ConfigError
from .http import Request, Response
from .settings import Settings
from .throttle import InLoopThrottle
from .utils import (
    accepts_named_parameter,
    accepts_positional_count,
    load_object,
    maybe_await,
)


class HttpDownloader:
    """Async HTTP downloader backed by httpx.

    It has no knowledge of accounts or browsers. Request-scoped settings are
    read from ``request.meta``: ``timeout`` overrides the download timeout and
    ``proxy`` selects an httpx client built for that proxy, so one downloader
    can rotate proxies per request.

    The throttle coordinates per-domain limits across every worker of the
    crawl; ``cookies`` is the active session's :class:`CookieJar`.
    """

    def __init__(self, settings: Settings, throttle: Any = None) -> None:
        self.settings = settings
        self.throttle = throttle or InLoopThrottle(settings)
        self.cookies: CookieJar | None = None
        self._clients: dict[str | None, Any] = {}

    def _client_for(self, request: Request) -> Any:
        import httpx

        proxy = request.meta.get("proxy")
        key = str(proxy) if proxy else None
        client = self._clients.get(key)
        if client is None:
            options: dict[str, Any] = {
                "follow_redirects": True,
                "timeout": httpx.Timeout(self.settings.download_timeout),
                "headers": {"User-Agent": self.settings.user_agent},
                "trust_env": self.settings.trust_env,
            }
            if key is not None:
                options["proxy"] = key
            client = httpx.AsyncClient(**options)
            self._clients[key] = client
        return client

    @staticmethod
    def _host(url: str) -> str:
        return urlsplit(url).netloc.lower()

    @staticmethod
    def _set_cookie_headers(response: Any) -> tuple[str, ...]:
        get_list = getattr(response.headers, "get_list", None)
        if get_list is not None:
            return tuple(get_list("set-cookie"))
        for key, value in response.headers.items():
            if key.lower() == "set-cookie":
                return (value,)
        return ()

    async def fetch(self, request: Request) -> Response:
        client = self._client_for(request)
        headers = dict(request.headers)
        if self.cookies is not None:
            headers = self.cookies.apply(request.url, headers)
        body = request.body
        host = self._host(request.url)
        async with self.throttle.slot(host) as token:
            try:
                response = await client.request(
                    request.method,
                    request.url,
                    headers=headers or None,
                    content=body if body is not None else None,
                    timeout=request.meta.get("timeout", self.settings.download_timeout),
                )
            except BaseException:
                await maybe_await(self.throttle.record(token, None))
                raise
            await maybe_await(self.throttle.record(token, response.status_code))
        set_cookies = self._set_cookie_headers(response)
        if self.cookies is not None and set_cookies:
            self.cookies.update_from_response(str(response.url), set_cookies)
        return Response(
            url=str(response.url),
            status=response.status_code,
            headers={key: value for key, value in response.headers.items()},
            body=response.content,
            request=request,
            meta=dict(request.meta),
            encoding=response.encoding,
            cookies=set_cookies,
        )

    async def close(self) -> None:
        clients, self._clients = self._clients, {}
        for client in clients.values():
            await client.aclose()


def build_downloader(settings: Settings, throttle: Any = None) -> Any:
    """Build the downloader named by ``DOWNLOADER``.

    The value may be a ``module:attr`` path, a class, a factory callable, or an
    instance. Callables are tried with ``(settings, throttle)``,
    ``(settings, throttle=...)`` and ``(settings)`` in that order. A class may
    also define ``from_settings``. The default is :class:`HttpDownloader`.
    """

    value = settings.downloader
    if value is None:
        return HttpDownloader(settings, throttle=throttle)
    if isinstance(value, str):
        value = load_object(value)
    if isinstance(value, type):
        value = getattr(value, "from_settings", None) or value
    elif hasattr(value, "fetch"):
        return value
    if not callable(value):
        raise ConfigError(
            f"DOWNLOADER must be a downloader instance, class or callable; "
            f"got {value!r}"
        )
    if accepts_named_parameter(value, "throttle"):
        return value(settings, throttle=throttle)
    if accepts_positional_count(value, 2):
        return value(settings, throttle)
    return value(settings)
