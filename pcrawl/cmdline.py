from __future__ import annotations

import sys

from .cli import main


def execute(argv: list[str] | None = None) -> None:
    """Run the pcrawl CLI from Python, Scrapy ``cmdline.execute`` style.

    ``argv`` mirrors ``sys.argv`` and includes the program name::

        from pcrawl.cmdline import execute
        execute(["pcrawl", "crawl", "example", "-a", "region=sh"])

    Raises ``SystemExit`` carrying the command exit code, matching the
    ``pcrawl`` console script.
    """

    if argv is None:
        argv = sys.argv
    raise SystemExit(main(argv[1:]))


__all__ = ["execute"]
