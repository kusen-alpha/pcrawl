from __future__ import annotations

import argparse
import sys

from . import __version__
from .commands import COMMANDS
from .commands import setting_overrides as _setting_overrides
from .exceptions import PcrawlError
from .project import init_env


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pcrawl", description="pcrawl command line")
    parser.add_argument("--version", action="version", version=f"pcrawl {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in COMMANDS.values():
        sub = subparsers.add_parser(command.name, help=command.help)
        command.add_arguments(sub)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = COMMANDS[args.command]
    try:
        changes = _setting_overrides(args, parser)
        if command.requires_project:
            init_env(getattr(args, "settings_module", None))
        return command.run(args, changes)
    except (PcrawlError, ImportError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
