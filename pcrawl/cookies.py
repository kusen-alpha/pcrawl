"""A small cookie jar scoped to one worker session.

Cookies are shared by every request a session sends, regardless of downloader
middleware. Path, ``Secure`` and ``SameSite`` attributes are accepted but not
enforced; matching is by domain only, which is what server-side login flows
and anti-bot cookies need.
"""

from __future__ import annotations

from collections.abc import Iterable
from email.utils import parsedate_to_datetime
from http.cookies import SimpleCookie
from time import time
from urllib.parse import urlsplit


class CookieJar:
    def __init__(self) -> None:
        self._cookies: dict[tuple[str, str], tuple[str, float | None]] = {}

    def clear(self) -> None:
        self._cookies.clear()

    def __len__(self) -> int:
        return len(self._cookies)

    @staticmethod
    def _host(url: str) -> str:
        return (urlsplit(url).hostname or "").lower()

    def update_from_response(self, url: str, set_cookie_headers: Iterable[str]) -> None:
        host = self._host(url)
        for header in set_cookie_headers:
            jar: SimpleCookie = SimpleCookie()
            try:
                jar.load(header)
            except Exception:
                continue
            for name, morsel in jar.items():
                domain = (morsel["domain"] or host).lstrip(".").lower()
                expires = self._expiry(morsel)
                if expires is not None and expires <= time():
                    self._cookies.pop((domain, name), None)
                    continue
                self._cookies[(domain, name)] = (morsel.value, expires)

    @staticmethod
    def _expiry(morsel: object) -> float | None:
        try:
            max_age = morsel["max-age"]  # type: ignore[index]
        except KeyError:
            max_age = ""
        if max_age:
            try:
                return time() + int(max_age)
            except ValueError:
                pass
        try:
            expires = morsel["expires"]  # type: ignore[index]
        except KeyError:
            expires = ""
        if expires:
            try:
                return parsedate_to_datetime(expires).timestamp()
            except (TypeError, ValueError):
                return None
        return None

    def apply(self, url: str, headers: dict[str, str]) -> dict[str, str]:
        host = self._host(url)
        now = time()
        pairs = [
            f"{name}={value}"
            for (domain, name), (value, expires) in list(self._cookies.items())
            if (domain == host or host.endswith("." + domain))
            and (expires is None or expires > now)
        ]
        if not pairs:
            return headers
        merged = dict(headers)
        existing_key = next(
            (key for key in merged if key.lower() == "cookie"),
            None,
        )
        if existing_key is not None:
            pairs.insert(0, merged[existing_key])
        merged[existing_key or "Cookie"] = "; ".join(pairs)
        return merged


__all__ = ["CookieJar"]
