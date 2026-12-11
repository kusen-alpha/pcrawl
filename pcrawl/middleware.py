from __future__ import annotations

import logging
from typing import Any

from .http import Request, Response
from .settings import Settings
from .utils import Caller, build_components, validate_component_hooks

logger = logging.getLogger("pcrawl.middleware")


class DownloaderMiddlewareManager:
    def __init__(self, settings: Settings, caller: Caller) -> None:
        self.caller = caller
        self.middlewares = build_components(settings.downloader_middlewares, settings)
        for middleware in self.middlewares:
            validate_component_hooks(
                caller,
                middleware,
                (
                    "open",
                    "close",
                    "process_request",
                    "process_response",
                    "process_exception",
                ),
            )

    async def open(self) -> None:
        for middleware in self.middlewares:
            hook = getattr(middleware, "open", None)
            if hook:
                await self.caller.call(hook)

    async def close(self) -> None:
        for middleware in reversed(self.middlewares):
            hook = getattr(middleware, "close", None)
            if hook:
                await self.caller.call(hook)

    async def process_request(
        self, request: Request, spider: Any, ctx: Any
    ) -> Any:
        for middleware in self.middlewares:
            hook = getattr(middleware, "process_request", None)
            if not hook:
                continue
            result = await self.caller.call(hook, request, spider, ctx=ctx)
            if result is not None:
                return result
        return None

    async def process_response(
        self,
        request: Request,
        response: Response,
        spider: Any,
        ctx: Any,
    ) -> Any:
        current = response
        for middleware in reversed(self.middlewares):
            hook = getattr(middleware, "process_response", None)
            if not hook:
                continue
            result = await self.caller.call(hook, request, current, spider, ctx=ctx)
            if result is not None:
                current = result
        return current

    async def process_exception(
        self,
        request: Request,
        exc: BaseException,
        spider: Any,
        ctx: Any,
    ) -> Any:
        for middleware in reversed(self.middlewares):
            hook = getattr(middleware, "process_exception", None)
            if not hook:
                continue
            result = await self.caller.call(hook, request, exc, spider, ctx=ctx)
            if result is not None:
                return result
        return None


class SpiderMiddlewareManager:
    def __init__(self, settings: Settings, caller: Caller) -> None:
        self.caller = caller
        self.middlewares = build_components(settings.spider_middlewares, settings)
        for middleware in self.middlewares:
            validate_component_hooks(
                caller, middleware, ("process_task", "process_item")
            )

    async def process_task(self, task: Any, spider: Any, ctx: Any) -> Any:
        current = task
        for middleware in self.middlewares:
            hook = getattr(middleware, "process_task", None)
            if hook:
                result = await self.caller.call(hook, current, spider, ctx=ctx)
                if result is not None:
                    current = result
        return current

    async def process_item(self, item: Any, spider: Any, ctx: Any) -> Any:
        current = item
        for middleware in self.middlewares:
            hook = getattr(middleware, "process_item", None)
            if hook:
                result = await self.caller.call(hook, current, spider, ctx=ctx)
                if result is not None:
                    current = result
        return current
