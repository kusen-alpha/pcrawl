from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Mapping
from typing import Any

from .exceptions import SyntaxMismatch
from .utils import Caller

logger = logging.getLogger("pcrawl.signals")

SPIDER_OPENED = "spider_opened"
SPIDER_CLOSED = "spider_closed"
SESSION_OPENED = "session_opened"
SESSION_CLOSED = "session_closed"
TASK_RECEIVED = "task_received"
TASK_SUCCEEDED = "task_succeeded"
TASK_FAILED = "task_failed"
TASK_DROPPED = "task_dropped"
REQUEST_RECEIVED = "request_received"
REQUEST_SUCCEEDED = "request_succeeded"
REQUEST_FAILED = "request_failed"
REQUEST_DROPPED = "request_dropped"
ITEM_SCRAPED = "item_scraped"
WORKER_STARTED = "worker_started"
WORKER_STOPPED = "worker_stopped"


class SignalManager:
    def __init__(self) -> None:
        self._handlers: dict[str, list[Callable[..., Any]]] = defaultdict(list)

    def connect(self, signal: str, handler: Callable[..., Any]) -> None:
        self._handlers[signal].append(handler)

    def disconnect(self, signal: str, handler: Callable[..., Any]) -> None:
        if handler in self._handlers[signal]:
            self._handlers[signal].remove(handler)

    async def send(self, signal: str, *, caller: Caller, **kwargs: Any) -> None:
        handlers = self._handlers.get(signal)
        if not handlers:
            return
        for handler in list(handlers):
            try:
                await caller.call(handler, kwargs=kwargs)
            except SyntaxMismatch:
                raise
            except Exception:
                logger.exception("signal handler failed: %s", signal)


class QueueSignalProxy(SignalManager):
    """Worker-side manager that forwards events to the parent process.

    Process-mode workers run their own ``SignalManager`` with no handlers;
    forwarding the event name plus a serializable summary lets the parent
    dispatch it through the handlers registered on the engine.
    """

    def __init__(self, queue: Any) -> None:
        super().__init__()
        self._queue = queue

    async def send(self, signal: str, *, caller: Caller, **kwargs: Any) -> None:
        try:
            self._queue.put_nowait((signal, signal_summary(kwargs)))
        except Exception:  # pragma: no cover - queue teardown races
            logger.debug("failed to forward signal %s", signal, exc_info=True)


def signal_summary(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """Flatten signal kwargs into values that survive a process queue."""

    from .http import Request, RequestFailure, Response
    from .task import Task

    summary: dict[str, Any] = {}
    for key, value in kwargs.items():
        if key == "item" and isinstance(value, Mapping):
            summary[key] = dict(value)
        elif key == "request" and isinstance(value, Request):
            summary[key] = {
                "id": value.id,
                "url": value.url,
                "method": value.method,
                "route": value.route,
            }
        elif key == "response" and isinstance(value, Response):
            summary[key] = {"url": value.url, "status": value.status}
        elif key == "task" and isinstance(value, Task):
            summary[key] = {
                "id": value.id,
                "route": value.route,
                "payload": dict(value.payload),
            }
        elif key == "failure" and isinstance(value, RequestFailure):
            exception = value.exception
            summary[key] = {
                "request": {"id": value.request.id, "url": value.request.url},
                "exception": (
                    None
                    if exception is None
                    else f"{type(exception).__name__}: {exception}"
                ),
                "retries": value.retries,
            }
        elif key == "exception":
            summary["error"] = (
                None if value is None else f"{type(value).__name__}: {value}"
            )
        elif key == "session":
            summary[key] = getattr(value, "worker_id", repr(value))
        elif isinstance(value, (str, int, float, bool)) or value is None:
            summary[key] = value
        else:
            summary[key] = repr(value)
    return summary
