from __future__ import annotations

import asyncio

import pytest

from pcrawl import (
    ConfigError,
    CrawlerEngine,
    Item,
    Request,
    Response,
    Settings,
    Spider,
)
from pcrawl.downloader import HttpDownloader, build_downloader


def test_build_downloader_defaults_to_http():
    assert isinstance(build_downloader(Settings()), HttpDownloader)


def test_build_downloader_honours_from_settings():
    seen = []

    class CustomDownloader:
        @classmethod
        def from_settings(cls, settings):
            seen.append(settings)
            return cls()

    throttle = object()
    settings = Settings(downloader=CustomDownloader)
    built = build_downloader(settings, throttle=throttle)
    assert isinstance(built, CustomDownloader)
    assert seen == [settings]


def test_build_downloader_passes_throttle_to_plain_classes():
    seen = []

    class CustomDownloader:
        def __init__(self, settings, throttle):
            seen.append((settings, throttle))

    throttle = object()
    settings = Settings(downloader=CustomDownloader)
    built = build_downloader(settings, throttle=throttle)
    assert isinstance(built, CustomDownloader)
    assert seen == [(settings, throttle)]


def test_build_downloader_accepts_a_positional_factory():
    def factory(settings, throttle):
        return {"settings": settings, "throttle": throttle}

    built = build_downloader(Settings(downloader=factory), throttle="t")
    assert built["throttle"] == "t"


def test_build_downloader_rejects_non_callable():
    with pytest.raises(ConfigError, match="DOWNLOADER"):
        build_downloader(Settings(downloader=object()))


def test_proxy_meta_selects_dedicated_clients():
    async def main():
        downloader = HttpDownloader(Settings())
        p1 = Request(url="http://a/", meta={"proxy": "http://proxy-1:8080"})
        p1_again = Request(url="http://b/", meta={"proxy": "http://proxy-1:8080"})
        p2 = Request(url="http://c/", meta={"proxy": "http://proxy-2:8080"})
        direct = Request(url="http://d/")
        first = await downloader._client_for(p1)
        assert await downloader._client_for(p1_again) is first
        assert await downloader._client_for(p2) is not first
        assert await downloader._client_for(direct) is not first
        await downloader.close()
        assert downloader._clients == {}

    asyncio.run(main())


class _OfflineDownloader:
    def __init__(self) -> None:
        self.cookies = None
        self.requests: list[Request] = []
        self.closed = False

    async def fetch(self, request: Request) -> Response:
        self.requests.append(request)
        return Response(
            url=request.url,
            status=200,
            headers={},
            body=b"<html><head><title>offline</title></head></html>",
            request=request,
        )

    async def close(self) -> None:
        self.closed = True


def test_engine_uses_the_configured_downloader():
    downloader = _OfflineDownloader()

    class OfflineSpider(Spider):
        name = "offline"
        start_urls = ("http://example.test/",)

        async def parse(self, response):
            yield Item(url=response.url, title=response.css("title::text").get())

    stats = CrawlerEngine(
        OfflineSpider,
        Settings(
            idle_timeout=0.15,
            claim_poll_interval=0.01,
            downloader=downloader,
        ),
    ).run()

    assert stats["item_scraped"] == 1
    assert [request.url for request in downloader.requests] == ["http://example.test/"]
    assert downloader.closed
