from __future__ import annotations

import csv
import json
import logging
import os
from pathlib import Path
from typing import Any

logger = logging.getLogger("pcrawl.feed")

_FORMATS = {"jsonl", "ndjson", "json", "csv"}


def feed_format(path: str | os.PathLike[str], explicit: str | None) -> str:
    if explicit:
        value = str(explicit).strip().lower()
        if value not in _FORMATS:
            raise ValueError(f"unknown feed format: {explicit!r}")
        return "jsonl" if value == "ndjson" else value
    suffix = Path(path).suffix.lower()
    if suffix in (".jsonl", ".ndjson"):
        return "jsonl"
    if suffix == ".json":
        return "json"
    if suffix == ".csv":
        return "csv"
    return "jsonl"


class FeedPipeline:
    """Writes every processed item as one JSON line into a worker-local file."""

    def __init__(self, settings: Any) -> None:
        self.settings = settings
        self._handle: Any = None

    def open_spider(self, spider: Any) -> None:
        root = getattr(self.settings, "feed_temp_dir", None)
        if not root:
            return
        path = Path(root) / f"feed-{os.getpid()}-{id(self)}.jsonl"
        # Streaming handle stays open for the spider's lifetime; close_spider owns it.
        self._handle = open(  # noqa: SIM115
            path,
            "a",
            encoding=self.settings.feed_encoding,
            buffering=1,
        )

    def process_item(self, item: Any, spider: Any, ctx: Any = None) -> Any:
        if self._handle is not None:
            payload = dict(item)
            self._handle.write(
                json.dumps(payload, ensure_ascii=False, default=str) + "\n"
            )
        return item

    def close_spider(self, spider: Any) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None


def merge_feeds(
    source_dir: str | os.PathLike[str],
    output: str | os.PathLike[str],
    *,
    append: bool = False,
    format: str | None = None,
    encoding: str = "utf-8",
) -> None:
    output_path = Path(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    target = feed_format(output_path, format)
    files = sorted(Path(source_dir).glob("*.jsonl"))

    if target == "jsonl":
        mode = "a" if append else "w"
        with open(output_path, mode, encoding=encoding) as out:
            for path in files:
                with open(path, encoding=encoding) as source:
                    for line in source:
                        out.write(line)

    elif target == "json":
        existing: list[Any] = []
        if append and output_path.is_file():
            text = output_path.read_text(encoding=encoding).strip()
            if text:
                loaded = json.loads(text)
                if not isinstance(loaded, list):
                    raise ValueError(
                        f"feed output {str(output_path)!r} is not a JSON array"
                    )
                existing = loaded
        with open(output_path, "w", encoding=encoding) as out:
            out.write("[\n")
            first = True
            for item in existing:
                if not first:
                    out.write(",\n")
                out.write(json.dumps(item, ensure_ascii=False, default=str))
                first = False
            for path in files:
                with open(path, encoding=encoding) as source:
                    for line in source:
                        item = line.rstrip("\n")
                        if not item:
                            continue
                        if not first:
                            out.write(",\n")
                        out.write(item)
                        first = False
            out.write("\n]\n")

    else:
        _merge_csv(files, output_path, append=append, encoding=encoding)


def _merge_csv(
    files: list[Path],
    output_path: Path,
    *,
    append: bool,
    encoding: str,
) -> None:
    fieldnames: list[str] = []
    if append and output_path.is_file():
        with open(output_path, newline="", encoding=encoding) as existing:
            header = next(csv.reader(existing), [])
        fieldnames = [str(name) for name in header]
    if not fieldnames:
        for path in files:
            with open(path, encoding=encoding) as source:
                for line in source:
                    if line.strip():
                        fieldnames = list(json.loads(line).keys())
                        break
            if fieldnames:
                break

    mode = "a" if append and output_path.is_file() else "w"
    with open(output_path, mode, newline="", encoding=encoding) as out:
        writer = csv.DictWriter(out, fieldnames=fieldnames, extrasaction="ignore")
        if mode == "w":
            writer.writeheader()
        for path in files:
            with open(path, encoding=encoding) as source:
                for line in source:
                    if not line.strip():
                        continue
                    item = json.loads(line)
                    writer.writerow(
                        {name: _csv_value(item.get(name)) for name in fieldnames}
                    )


def _csv_value(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value
