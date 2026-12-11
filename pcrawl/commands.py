from __future__ import annotations

import argparse
import ast
import importlib
import importlib.util
import json
import re
from collections.abc import Mapping
from pathlib import Path
from string import Template
from typing import Any

from .engine import CrawlerEngine
from .exceptions import ConfigError, UsageError
from .log import configure_logging, log_pcrawl_info
from .project import CONFIG_FILE, resolve_settings_module
from .settings import Settings
from .spiderloader import SpiderLoader

_PROJECT_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SPIDER_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

NO_PROJECT_MESSAGE = (
    "not inside a pcrawl project (no pcrawl.cfg, PCRAWL_SETTINGS_MODULE "
    "or --settings-module)"
)


def template_path(*parts: str) -> Path:
    return Path(__file__).resolve().parent / "templates" / Path(*parts)


def _render(source: Path, target: Path, values: Mapping[str, Any]) -> None:
    text = Template(source.read_text(encoding="utf-8")).substitute(dict(values))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def _copy(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source.read_text(encoding="utf-8"), encoding="utf-8")


def camel_case(name: str) -> str:
    return "".join(part.capitalize() for part in name.split("_")) or name


def project_settings(args: argparse.Namespace, changes: Mapping[str, Any]) -> tuple[str, Settings]:
    module = resolve_settings_module(getattr(args, "settings_module", None))
    if module is None:
        raise UsageError(NO_PROJECT_MESSAGE)
    return module, Settings.load(settings_module=module, overrides=changes)


def _add_settings_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--settings-module",
        help="project settings module, e.g. 'myproject.settings' "
        "(defaults to PCRAWL_SETTINGS_MODULE or pcrawl.cfg)",
    )
    parser.add_argument(
        "-s",
        "--set",
        dest="settings",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="override a setting, repeatable; values accept Python literals",
    )


def _add_log_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--loglevel", "--log-level", dest="log_level")
    parser.add_argument("--logfile")
    parser.add_argument("--nolog", action="store_true", help="disable logging")


def _coerce_setting(value: str) -> Any:
    stripped = value.strip()
    lowered = stripped.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    try:
        return ast.literal_eval(stripped)
    except (ValueError, SyntaxError):
        return stripped


def spider_arg_overrides(args: argparse.Namespace) -> dict[str, Any]:
    overrides: dict[str, Any] = {}
    for item in getattr(args, "spider_args", []) or []:
        if "=" not in item:
            raise UsageError(f"-a expects NAME=VALUE, got {item!r}")
        name, raw_value = item.split("=", 1)
        name = name.strip()
        if not name:
            raise UsageError(f"-a expects a non-empty name, got {item!r}")
        overrides[name] = _coerce_setting(raw_value)
    return overrides


def setting_overrides(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
) -> dict[str, Any]:
    changes: dict[str, Any] = {}
    for field in ("workers", "keep_alive"):
        value = getattr(args, field, None)
        if value is not None:
            changes[field] = value
    output = getattr(args, "output", None)
    output_append = getattr(args, "output_append", None)
    if output and output_append:
        parser.error("-O/--output and -o/--output-append are mutually exclusive")
    if output:
        changes["FEED_OUTPUT"] = output
        changes["FEED_APPEND"] = False
    elif output_append:
        changes["FEED_OUTPUT"] = output_append
        changes["FEED_APPEND"] = True
    if getattr(args, "log_level", None):
        changes["LOG_LEVEL"] = args.log_level
        changes["LOG_ENABLED"] = True
    if getattr(args, "logfile", None):
        changes["LOG_FILE"] = args.logfile
        changes["LOG_ENABLED"] = True
    if getattr(args, "nolog", False):
        changes["LOG_ENABLED"] = False
        changes["LOG_FILE"] = None
    for item in getattr(args, "settings", []) or []:
        if "=" not in item:
            parser.error(f"-s/--set expects KEY=VALUE, got {item!r}")
        key, raw_value = item.split("=", 1)
        key = key.strip()
        if not key:
            parser.error(f"-s/--set expects a non-empty key, got {item!r}")
        changes[key] = _coerce_setting(raw_value)
    return changes


class Command:
    name: str
    help: str
    requires_project: bool = True

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        raise NotImplementedError

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        raise NotImplementedError


class StartProjectCommand(Command):
    name = "startproject"
    help = "create a new pcrawl project"
    requires_project = False

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("project_name", metavar="NAME")
        parser.add_argument(
            "project_dir",
            nargs="?",
            default=None,
            help="destination directory (defaults to NAME)",
        )

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        project_name = args.project_name
        if not _PROJECT_NAME_RE.match(project_name):
            raise UsageError(
                f"{project_name!r} is not a valid project name; use letters, "
                "digits and underscores, starting with a letter or underscore"
            )
        if importlib.util.find_spec(project_name) is not None:
            raise UsageError(f"module {project_name!r} is already importable")

        project_dir = Path(args.project_dir or project_name)
        config_file = project_dir / CONFIG_FILE
        if config_file.exists():
            raise UsageError(f"{config_file} already exists")

        module_dir = project_dir / project_name
        values = {
            "project_name": project_name,
            "Projectname": camel_case(project_name),
        }
        _render(template_path("project", "pcrawl.cfg"), config_file, values)
        _copy(
            template_path("project", "module", "__init__.py"),
            module_dir / "__init__.py",
        )
        _render(
            template_path("project", "module", "settings.py.tmpl"),
            module_dir / "settings.py",
            values,
        )
        _render(
            template_path("project", "module", "items.py.tmpl"),
            module_dir / "items.py",
            values,
        )
        _render(
            template_path("project", "module", "pipelines.py.tmpl"),
            module_dir / "pipelines.py",
            values,
        )
        _render(
            template_path("project", "module", "middlewares.py.tmpl"),
            module_dir / "middlewares.py",
            values,
        )
        _copy(
            template_path("project", "module", "spiders", "__init__.py"),
            module_dir / "spiders" / "__init__.py",
        )
        print(f"New pcrawl project created in {project_dir}")
        print()
        print("You can start your first spider with:")
        print("    pcrawl genspider example example.com")
        return 0


class GenSpiderCommand(Command):
    name = "genspider"
    help = "generate a spider from a template"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("name", metavar="NAME")
        parser.add_argument("domain", metavar="DOMAIN")
        parser.add_argument("--force", action="store_true")
        _add_settings_args(parser)

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        name = args.name
        if not _SPIDER_NAME_RE.match(name):
            raise UsageError(
                f"{name!r} is not a valid spider name; use letters, digits and "
                "underscores, starting with a letter or underscore"
            )
        _, settings = project_settings(args, changes)
        module = settings.get("NEWSPIDER_MODULE")
        if not module:
            raise UsageError("NEWSPIDER_MODULE is not set in your project settings")
        package = importlib.import_module(str(module))
        package_file = getattr(package, "__file__", None)
        if package_file is None:
            raise UsageError(f"cannot locate the spiders directory for {module!r}")

        target = Path(package_file).parent / f"{name}.py"
        if target.exists() and not args.force:
            raise UsageError(
                f"{target} already exists; pass --force to overwrite it"
            )
        domain = args.domain
        for prefix in ("http://", "https://"):
            if domain.startswith(prefix):
                domain = domain[len(prefix):]
        _render(
            template_path("spiders", "basic.tmpl"),
            target,
            {
                "name": name,
                "domain": domain,
                "Classname": f"{camel_case(name)}Spider",
            },
        )
        print(f"Created spider {name!r} using template 'basic' in module:")
        print(f"  {module}.{name}")
        return 0


class CrawlCommand(Command):
    name = "crawl"
    help = "run a spider registered in the project"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "spider", metavar="NAME", help="spider name registered in SPIDER_MODULES"
        )
        parser.add_argument(
            "-a",
            dest="spider_args",
            action="append",
            default=[],
            metavar="NAME=VALUE",
            help="pass a spider argument, repeatable; values accept Python literals",
        )
        parser.add_argument(
            "--mode",
            choices=("inline", "thread", "process"),
            default="inline",
            help="execution topology; the spider syntax is fixed by its base "
            "class (default: inline)",
        )
        parser.add_argument("--workers", type=int)
        parser.add_argument("--keep-alive", action="store_true", default=None)
        parser.add_argument(
            "-O",
            "--output",
            help="write scraped items to this file, overwriting it",
        )
        parser.add_argument(
            "-o",
            "--output-append",
            help="append scraped items to this file",
        )
        _add_log_args(parser)
        _add_settings_args(parser)
        parser.add_argument("--json", action="store_true", help="print final stats as JSON")

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        if args.output and args.output_append:
            raise UsageError("-O/--output and -o/--output-append are mutually exclusive")
        module, project = project_settings(args, changes)
        loader = SpiderLoader(project)
        try:
            spider_cls = loader.load(args.spider)
        except KeyError:
            raise UsageError(f"Spider not found: {args.spider}") from None
        engine = CrawlerEngine(
            spider_cls,
            changes,
            mode=args.mode,
            settings_module=module,
            spider_args=spider_arg_overrides(args),
        )
        configure_logging(engine.settings)
        log_pcrawl_info(engine.settings)
        stats = engine.run()
        if args.json:
            print(json.dumps(stats, indent=2, sort_keys=True))
        else:
            print(f"pcrawl finished: {stats}")
        return 0


class ListCommand(Command):
    name = "list"
    help = "list registered spider names"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        _add_settings_args(parser)

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        _, project = project_settings(args, changes)
        for name in sorted(SpiderLoader(project).list()):
            print(name)
        return 0


class SettingsCommand(Command):
    name = "settings"
    help = "print the merged project settings"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--get", nargs="+", metavar="NAME")
        parser.add_argument("--getbool", nargs="+", metavar="NAME")
        parser.add_argument("--getint", nargs="+", metavar="NAME")
        parser.add_argument("--getfloat", nargs="+", metavar="NAME")
        parser.add_argument("--getlist", nargs="+", metavar="NAME")
        parser.add_argument("--spider", help="merge this spider's custom_settings")
        _add_settings_args(parser)

    def run(self, args: argparse.Namespace, changes: Mapping[str, Any]) -> int:
        _, settings = project_settings(args, changes)
        if args.spider:
            loader = SpiderLoader(settings)
            try:
                spider_cls = loader.load(args.spider)
            except KeyError:
                raise UsageError(f"Spider not found: {args.spider}") from None
            if getattr(spider_cls, "settings", None) is not None:
                raise ConfigError(
                    "Spider.settings is no longer supported; use "
                    "Spider.custom_settings instead"
                )
            settings = settings.copy().merge(
                getattr(spider_cls, "custom_settings", None),
                label="Spider.custom_settings",
            )

        requested = False
        for flag in ("get", "getbool", "getint", "getfloat", "getlist"):
            names = getattr(args, flag, None)
            if not names:
                continue
            requested = True
            for name in names:
                print(getattr(settings, flag)(name))
        if not requested:
            for key, value in settings.items():
                print(f"{key} = {value!r}")
        return 0


COMMANDS: dict[str, Command] = {
    command.name: command
    for command in (
        StartProjectCommand(),
        GenSpiderCommand(),
        CrawlCommand(),
        ListCommand(),
        SettingsCommand(),
    )
}

__all__ = [
    "COMMANDS",
    "Command",
    "NO_PROJECT_MESSAGE",
    "camel_case",
    "setting_overrides",
    "spider_arg_overrides",
    "template_path",
]
