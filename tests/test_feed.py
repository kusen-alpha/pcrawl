from __future__ import annotations

import csv
import json

from pcrawl import CrawlerEngine, Item, Settings, Spider, Task
from pcrawl.feed import merge_feeds


def _write_source(directory, name: str, items: list[dict]) -> None:
    with open(directory / name, "w", encoding="utf-8") as handle:
        for item in items:
            handle.write(json.dumps(item) + "\n")


def test_merge_feeds_jsonl_and_append(tmp_path):
    source = tmp_path / "src"
    source.mkdir()
    _write_source(source, "a.jsonl", [{"n": 1}, {"n": 2}])
    _write_source(source, "b.jsonl", [{"n": 3}])

    output = tmp_path / "out.jsonl"
    merge_feeds(source, output)
    assert [json.loads(line) for line in output.read_text().splitlines()] == [
        {"n": 1},
        {"n": 2},
        {"n": 3},
    ]

    merge_feeds(source, output, append=True)
    assert len(output.read_text().splitlines()) == 6


def test_merge_feeds_json_array(tmp_path):
    source = tmp_path / "src"
    source.mkdir()
    _write_source(source, "a.jsonl", [{"n": 1}, {"n": 2}])

    output = tmp_path / "out.json"
    merge_feeds(source, output)
    assert json.loads(output.read_text()) == [{"n": 1}, {"n": 2}]

    merge_feeds(source, output, append=True)
    assert json.loads(output.read_text()) == [{"n": 1}, {"n": 2}, {"n": 1}, {"n": 2}]


def test_merge_feeds_csv_encodes_nested_values(tmp_path):
    source = tmp_path / "src"
    source.mkdir()
    _write_source(source, "a.jsonl", [{"n": 1, "tags": ["x"], "meta": {"k": 1}}])

    output = tmp_path / "out.csv"
    merge_feeds(source, output)

    with open(output, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows == [{"n": "1", "tags": '["x"]', "meta": '{"k": 1}'}]


def test_engine_writes_jsonl_feed(tmp_path):
    class FeedSpider(Spider):
        name = "feed"

        async def start_tasks(self):
            for index in range(3):
                yield Task(payload={"index": index})

        async def start_requests(self, task, ctx):
            yield Item(index=task.payload["index"])

    output = tmp_path / "items.jsonl"
    stats = CrawlerEngine(
        FeedSpider,
        Settings(
            idle_timeout=0.15,
            claim_poll_interval=0.01,
            shutdown_timeout=10,
            feed_output=str(output),
        ),
    ).run()

    assert stats["item_scraped"] == 3
    assert [json.loads(line) for line in output.read_text().splitlines()] == [
        {"index": 0},
        {"index": 1},
        {"index": 2},
    ]


def test_engine_feed_csv_from_cli_style_settings(tmp_path):
    class FeedSpider(Spider):
        name = "feed-csv"

        async def start_tasks(self):
            yield Task(payload={})

        async def start_requests(self, task, ctx):
            yield Item(name="alpha", value=1)

    output = tmp_path / "items.csv"
    CrawlerEngine(
        FeedSpider,
        Settings(
            idle_timeout=0.15,
            claim_poll_interval=0.01,
            shutdown_timeout=10,
            feed_output=str(output),
        ),
    ).run()

    with open(output, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows == [{"name": "alpha", "value": "1"}]
