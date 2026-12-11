from __future__ import annotations

from pcrawl import Item, Response, Settings, Spider


class SimpleSpider(Spider):
    """The smallest Scrapy-shaped spider: URLs in, items out."""

    name = "simple-http"
    start_urls = ("https://example.com/",)
    custom_settings = Settings(workers=2, download_timeout=10)

    async def parse(self, response: Response):
        yield Item(
            url=response.url,
            status=response.status,
            title=response.css("title::text").get("").strip(),
        )
