from __future__ import annotations

import base64
import json as jsonlib
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin as _urljoin

from .utils import serialize_callable

# Single source of truth for the serialized Request shape.  ``to_dict``,
# ``from_dict`` and ``copy`` all walk this tuple, so adding a field cannot
# silently miss one of the three.
_REQUEST_FIELDS: tuple[str, ...] = (
    "id",
    "url",
    "method",
    "headers",
    "body",
    "callback",
    "errback",
    "meta",
    "cb_kwargs",
    "priority",
    "dont_filter",
    "route",
    "retries",
    "max_retries",
    "parent_task_id",
)

_REQUEST_COERCERS: dict[str, Callable[[Any], Any]] = {
    "id": lambda value: str(value or uuid.uuid4().hex),
    "method": lambda value: str(value or "GET"),
    "headers": lambda value: dict(value or {}),
    "callback": lambda value: value,
    "errback": lambda value: value,
    "meta": lambda value: dict(value or {}),
    "cb_kwargs": lambda value: dict(value or {}),
    "priority": lambda value: int(value or 0),
    "dont_filter": bool,
    "route": lambda value: str(value or ""),
    "retries": lambda value: int(value or 0),
    "max_retries": lambda value: value,
    "parent_task_id": lambda value: value,
}


@dataclass
class Request:
    """A schedulable HTTP request, modelled after Scrapy's Request.

    A ``Request`` is a unit of work in the request queue, not something a
    spider executes inline. Yield it from ``start_requests`` or a callback and
    the runtime will schedule it independently.
    """

    url: str
    method: str = "GET"
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes | str | None = None
    callback: str | Callable[..., Any] | None = None
    errback: str | Callable[..., Any] | None = None
    meta: dict[str, Any] = field(default_factory=dict)
    cb_kwargs: dict[str, Any] = field(default_factory=dict)
    priority: int = 0
    dont_filter: bool = False
    route: str = ""
    retries: int = 0
    max_retries: int | None = None
    parent_task_id: str | None = None
    id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def copy(self, **changes: Any) -> Request:
        data: dict[str, Any] = {name: getattr(self, name) for name in _REQUEST_FIELDS}
        data["headers"] = dict(self.headers)
        data["meta"] = dict(self.meta)
        data["cb_kwargs"] = dict(self.cb_kwargs)
        data.update(changes)
        return Request(**data)

    def to_dict(self) -> dict[str, Any]:
        body = self.body
        body_encoding = None
        if isinstance(body, bytes):
            body = base64.b64encode(body).decode("ascii")
            body_encoding = "base64"
        data: dict[str, Any] = {name: getattr(self, name) for name in _REQUEST_FIELDS}
        data["body"] = body
        data["body_encoding"] = body_encoding
        data["headers"] = dict(self.headers)
        data["callback"] = serialize_callable(self.callback)
        data["errback"] = serialize_callable(self.errback)
        data["meta"] = dict(self.meta)
        data["cb_kwargs"] = dict(self.cb_kwargs)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Request:
        body = data.get("body")
        if data.get("body_encoding") == "base64" and isinstance(body, str):
            body = base64.b64decode(body)
        fields: dict[str, Any] = {}
        for name in _REQUEST_FIELDS:
            if name == "url":
                fields[name] = str(data[name])
            elif name == "body":
                fields[name] = body
            elif name == "parent_task_id":
                fields[name] = data.get("parent_task_id") or data.get("task_id")
            else:
                fields[name] = _REQUEST_COERCERS[name](data.get(name))
        return cls(**fields)


@dataclass
class Response:
    url: str
    status: int
    headers: dict[str, str]
    body: bytes
    request: Request
    meta: dict[str, Any] = field(default_factory=dict)
    encoding: str | None = None
    cookies: tuple[str, ...] = ()
    _selector: Any = field(default=None, init=False, repr=False, compare=False)
    _base_url: str | None = field(default=None, init=False, repr=False, compare=False)

    @property
    def text(self) -> str:
        return self.body.decode(self.encoding or "utf-8", errors="replace")

    def json(self) -> Any:
        return jsonlib.loads(self.text)

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 400

    @property
    def selector(self) -> Any:
        if self._selector is None:
            from parsel import Selector

            self._selector = Selector(
                text=self.text,
                base_url=self.base_url,
                type="html",
            )
        return self._selector

    @property
    def base_url(self) -> str:
        if self._base_url is None:
            from parsel import Selector

            href = Selector(text=self.text, type="html").xpath("//base/@href").get()
            self._base_url = _urljoin(self.url, href) if href else self.url
        return self._base_url

    def css(self, query: str) -> Any:
        return self.selector.css(query)

    def xpath(self, query: str) -> Any:
        return self.selector.xpath(query)

    def urljoin(self, url: str) -> str:
        return _urljoin(self.base_url, url)

    def follow(
        self,
        url: str | Request | Any,
        callback: str | Callable[..., Any] | None = None,
        **kwargs: Any,
    ) -> Request:
        """Build a ``Request`` for a link and keep the current callback by default."""

        if isinstance(url, Request):
            request = url
            if callback is not None:
                request.callback = callback
            return request
        if hasattr(url, "get"):
            url = url.get()
        callback = callback or self.request.callback
        changes: dict[str, Any] = {
            "url": self.urljoin(str(url)),
            "callback": callback,
            "method": "GET",
            "id": uuid.uuid4().hex,
            "retries": 0,
        }
        changes.update(kwargs)
        return self.request.copy(**changes)

    def follow_all(
        self,
        urls: Any,
        callback: str | Callable[..., Any] | None = None,
        **kwargs: Any,
    ) -> Iterator[Request]:
        for url in urls:
            yield self.follow(url, callback=callback, **kwargs)


@dataclass
class RequestFailure:
    """The object passed to ``Request.errback``."""

    request: Request
    exception: BaseException | None = None
    response: Response | None = None
    retries: int = 0
