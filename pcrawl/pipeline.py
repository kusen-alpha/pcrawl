from __future__ import annotations

import logging
from typing import Any

from .item import Item
from .settings import Settings
from .utils import Caller, build_components, validate_component_hooks

logger = logging.getLogger("pcrawl.pipeline")


class PipelineManager:
    def __init__(self, settings: Settings, caller: Caller) -> None:
        self.caller = caller
        self.pipelines = build_components(settings.item_pipelines, settings)
        for pipeline in self.pipelines:
            validate_component_hooks(
                caller,
                pipeline,
                ("open_spider", "close_spider", "process_item"),
            )
        self._feed: Any = None
        if settings.feed_output and settings.feed_temp_dir:
            from .feed import FeedPipeline

            self._feed = FeedPipeline(settings)

    async def open(self, spider: Any) -> None:
        for pipeline in self.pipelines:
            hook = getattr(pipeline, "open_spider", None)
            if hook:
                await self.caller.call(hook, spider)
        if self._feed is not None:
            self._feed.open_spider(spider)

    async def close(self, spider: Any) -> None:
        if self._feed is not None:
            self._feed.close_spider(spider)
        for pipeline in reversed(self.pipelines):
            hook = getattr(pipeline, "close_spider", None)
            if hook:
                await self.caller.call(hook, spider)

    async def process_item(self, item: Item, spider: Any, ctx: Any) -> Item:
        current = item
        for pipeline in self.pipelines:
            hook = getattr(pipeline, "process_item", None)
            if not hook:
                continue
            result = await self.caller.call(hook, current, spider, ctx=ctx)
            if result is not None:
                current = result if isinstance(result, Item) else Item(result)
        if self._feed is not None:
            fed = self._feed.process_item(current, spider, ctx)
            if fed is not None:
                current = fed if isinstance(fed, Item) else Item(fed)
        return current
