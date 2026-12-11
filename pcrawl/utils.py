from __future__ import annotations

import asyncio
import functools
import hashlib
import importlib
import inspect
import json
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable, Mapping
from typing import Any, Literal, cast, overload
from urllib.parse import urldefrag

from .exceptions import ConfigError, SyntaxMismatch

SpiderSyntax = Literal["async", "sync"]

_UNSET = object()
_END = object()


def load_object(path: str) -> Any:
    """Load ``module:attr`` or ``module.attr``."""

    if ":" in path:
        module_name, attr_path = path.split(":", 1)
    else:
        module_name, _, attr_path = path.rpartition(".")
    if not module_name or not attr_path:
        raise ValueError(f"invalid object path: {path!r}")
    obj: Any = importlib.import_module(module_name)
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    return obj


def object_path(obj: Any) -> str:
    return f"{obj.__module__}:{obj.__qualname__}"


def component_entries(values: Any) -> list[tuple[Any, int | float]]:
    """Normalize a Scrapy-style component declaration.

    Accepts a mapping ``{component: priority}``, a sequence of components, or
    a sequence of ``(component, priority)`` pairs. Lower priority runs first.
    """

    if not values:
        return []
    if isinstance(values, Mapping):
        return sorted(values.items(), key=lambda item: item[1])
    try:
        items = list(values)
    except TypeError:
        items = [values]
    entries: list[tuple[Any, int | float]] = []
    for index, item in enumerate(items):
        if (
            isinstance(item, tuple)
            and len(item) == 2
            and isinstance(item[1], (int, float))
        ):
            entries.append((item[0], item[1]))
        else:
            entries.append((item, index))
    return sorted(entries, key=lambda item: item[1])


def build_components(values: Any, settings: Any) -> list[Any]:
    result: list[Any] = []
    for value, _priority in component_entries(values):
        if isinstance(value, str):
            value = load_object(value)
        if isinstance(value, type):
            factory = getattr(value, "from_settings", None)
            value = factory(settings) if factory else value()
        result.append(value)
    return result


def _ctx_arguments(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    ctx: Any,
    *,
    leading: bool,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Attach ``ctx`` when the callable declares a ``ctx``/``context`` param.

    This is the only signature sniffing pcrawl keeps: the contract fixes every
    other parameter position, so presence of the context parameter is the sole
    optional shape.
    """

    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return args, {}
    param = signature.parameters.get("ctx")
    if param is None:
        param = signature.parameters.get("context")
    if param is None:
        return args, {}
    if param.kind is inspect.Parameter.KEYWORD_ONLY:
        return args, {param.name: ctx}
    if param.kind is inspect.Parameter.VAR_POSITIONAL:
        return ((ctx, *args) if leading else (*args, ctx)), {}
    if leading:
        return (ctx, *args), {}
    return (*args, ctx), {}


def _run_sync(func: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    return func(*args, **kwargs)


def _next(iterator: Any) -> Any:
    try:
        return next(iterator)
    except StopIteration:
        return _END


async def _iter_offloop(iterator: Any) -> AsyncIterator[Any]:
    """Pull a synchronous iterator item by item from a worker thread."""

    while True:
        item = await asyncio.to_thread(_next, iterator)
        if item is _END:
            return
        yield item


def _unwrap_callable(func: Any) -> Any:
    while isinstance(func, functools.partial):
        func = func.func
    return func


def _callable_name(func: Any) -> str:
    target = _unwrap_callable(func)
    name = getattr(target, "__qualname__", None)
    return str(name or type(target).__qualname__)


def callable_syntax(func: Any) -> SpiderSyntax | None:
    """Classify a callable as ``async`` or ``sync``; ``None`` if unknown."""

    target = _unwrap_callable(func)
    if inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target):
        return "async"
    if (
        inspect.isfunction(target)
        or inspect.ismethod(target)
        or inspect.isbuiltin(target)
    ):
        return "sync"
    call = None
    for base in type(target).__mro__:
        if "__call__" in base.__dict__:
            call = base.__dict__["__call__"]
            break
    if call is not None:
        if inspect.iscoroutinefunction(call) or inspect.isasyncgenfunction(call):
            return "async"
        return "sync"
    return None


def ensure_callable_syntax(func: Any, syntax: SpiderSyntax) -> None:
    """Raise :class:`SyntaxMismatch` when ``func`` belongs to the other syntax."""

    actual = callable_syntax(func)
    if actual is None or actual == syntax:
        return
    name = _callable_name(func)
    if syntax == "async":
        raise SyntaxMismatch(
            f"{name} is a sync-syntax callable but this spider uses async "
            "syntax; write it with async def or subclass SyncSpider"
        )
    raise SyntaxMismatch(
        f"{name} is an async-syntax callable but this spider uses sync "
        "syntax; write it with def or subclass Spider"
    )


def validate_component_hooks(
    caller: Caller, component: Any, names: Iterable[str]
) -> None:
    """Reject declared component hooks that do not match the spider syntax."""

    for name in names:
        hook = getattr(component, name, None)
        if hook is not None:
            caller.ensure(hook)


class Caller:
    """Invoke user code according to the run's declared spider syntax.

    ``sync`` syntax calls run off the event loop when ``offload_sync`` is set
    (inline mode); thread/process workers call them directly on their own
    thread. ``async`` syntax awaits awaitables and accepts plain values from
    framework-owned components.
    """

    def __init__(self, syntax: SpiderSyntax, *, offload_sync: bool = False) -> None:
        self.syntax = syntax
        self.offload_sync = offload_sync

    def ensure(self, func: Any) -> None:
        """Reject a callable of the opposite syntax before it is invoked."""

        ensure_callable_syntax(func, self.syntax)

    def _check_sync_result(self, result: Any) -> Any:
        if inspect.isawaitable(result):
            close = getattr(result, "close", None)
            if close is not None:
                close()
            raise ConfigError(
                "a synchronous spider/component returned an awaitable; write "
                "the hook with async syntax on a Spider, or keep it plain on a "
                "SyncSpider"
            )
        return result

    async def call(
        self,
        func: Callable[..., Any],
        *args: Any,
        ctx: Any = _UNSET,
        kwargs: Mapping[str, Any] | None = None,
        ctx_leading: bool = False,
        **extra: Any,
    ) -> Any:
        call_kwargs = dict(kwargs or {})
        call_kwargs.update(extra)
        self.ensure(func)
        call_args = args
        if ctx is not _UNSET:
            call_args, ctx_kwargs = _ctx_arguments(
                func, call_args, ctx, leading=ctx_leading
            )
            overlap = call_kwargs.keys() & ctx_kwargs.keys()
            if overlap:
                raise ConfigError(
                    f"hook arguments collide with its context parameter: {sorted(overlap)}"
                )
            call_kwargs.update(ctx_kwargs)
        if self.syntax == "async":
            result = func(*call_args, **call_kwargs)
            if inspect.isawaitable(result):
                result = await result
            return result
        if self.offload_sync:
            result = await asyncio.to_thread(_run_sync, func, call_args, call_kwargs)
        else:
            result = func(*call_args, **call_kwargs)
        return self._check_sync_result(result)

    async def results(
        self,
        func: Callable[..., Any],
        *args: Any,
        ctx: Any = _UNSET,
        kwargs: Mapping[str, Any] | None = None,
        ctx_leading: bool = False,
        **extra: Any,
    ) -> AsyncIterator[Any]:
        """Call ``func`` and normalize its result into a stream.

        Mappings are single results so an ``Item`` dict is not iterated key by
        key. Synchronous iterables from ``inline``-mode blocking spiders are
        pulled from a worker thread item by item.
        """

        value = await self.call(
            func, *args, ctx=ctx, kwargs=kwargs, ctx_leading=ctx_leading, **extra
        )
        if value is None:
            return
        if isinstance(value, (str, bytes, bytearray, Mapping)):
            yield value
            return
        if hasattr(value, "__aiter__") or isinstance(value, AsyncIterable):
            async for item in value:
                yield item
            return
        if isinstance(value, Iterable):
            if self.syntax == "sync" and self.offload_sync:
                async for item in _iter_offloop(iter(value)):
                    yield item
                return
            for item in value:
                yield item
            return
        yield value


def accepts_ctx(func: Callable[..., Any]) -> bool:
    """Whether a callable declares a ``ctx``/``context`` parameter."""

    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return False
    return "ctx" in signature.parameters or "context" in signature.parameters


def serialize_callable(value: Any) -> str | None:
    """Serialize a callback for shared-memory queues."""

    if value is None or isinstance(value, str):
        return value
    if inspect.ismethod(value):
        return value.__name__
    if inspect.isfunction(value):
        return object_path(value)
    raise ConfigError(
        "request callbacks/errbacks must be strings, module-level functions "
        "or bound spider methods to be queued across processes"
    )


def request_fingerprint(request: Any) -> str:
    """Stable fingerprint for request deduplication."""

    url = urldefrag(request.url)[0]
    body = request.body
    if isinstance(body, str):
        body = body.encode()
    digest = hashlib.sha1()
    digest.update(str(request.method).upper().encode())
    digest.update(b"\0")
    digest.update(url.encode())
    digest.update(b"\0")
    digest.update(body or b"")
    return digest.hexdigest()


def task_fingerprint(task: Any) -> str:
    """Stable fingerprint for task deduplication: route + canonical payload.

    Identity fields (``id``, ``created_at``, ``retries``, ``priority``) are
    excluded so a replayed task keeps matching its original fingerprint.
    """

    payload = json.dumps(
        task.payload, sort_keys=True, ensure_ascii=False, default=repr
    )
    digest = hashlib.sha1()
    digest.update(str(task.route).encode())
    digest.update(b"\0")
    digest.update(payload.encode())
    return digest.hexdigest()


@overload
def resolve_callable(
    spider: Any, value: Any, default: Callable[..., Any]
) -> Callable[..., Any]: ...


@overload
def resolve_callable(
    spider: Any, value: Any, default: None = None
) -> Callable[..., Any] | None: ...


def resolve_callable(
    spider: Any,
    value: Any,
    default: Callable[..., Any] | None = None,
) -> Callable[..., Any] | None:
    if value is None:
        return default
    if isinstance(value, str):
        resolved = getattr(spider, value, None)
        if resolved is not None:
            if not callable(resolved):
                raise TypeError(f"spider attribute {value!r} is not callable")
            return cast(Callable[..., Any], resolved)
        try:
            resolved = load_object(value)
        except (ValueError, ImportError, AttributeError) as exc:
            raise AttributeError(
                f"spider {getattr(spider, 'name', spider)!r} has no method {value!r} "
                "and it is not an importable function"
            ) from exc
        if not callable(resolved):
            raise TypeError(f"{value!r} is not callable")
        return cast(Callable[..., Any], resolved)
    if callable(value):
        return cast(Callable[..., Any], value)
    raise TypeError(f"callback must be a string or callable, got {type(value)!r}")


async def sleep(seconds: float) -> None:
    if seconds > 0:
        await asyncio.sleep(seconds)
