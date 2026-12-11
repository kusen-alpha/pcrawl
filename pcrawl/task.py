from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

# Single source of truth for the serialized Task shape: ``to_dict`` and
# ``from_dict`` both walk this tuple.
_TASK_FIELDS: tuple[str, ...] = (
    "id",
    "route",
    "payload",
    "priority",
    "retries",
    "max_retries",
    "created_at",
    "dont_filter",
)

_TASK_COERCERS: dict[str, Callable[[Any], Any]] = {
    "id": lambda value: str(value or uuid.uuid4().hex),
    "route": lambda value: str(value or ""),
    "payload": lambda value: dict(value or {}),
    "priority": lambda value: int(value or 0),
    "retries": lambda value: int(value or 0),
    "max_retries": lambda value: value,
    "created_at": lambda value: float(value or time.time()),
    "dont_filter": bool,
}


@dataclass
class Task:
    """A durable business unit in the task queue.

    ``Task`` deliberately carries no HTTP fields. Override
    ``Spider.start_requests(task, ctx)`` to turn a task into one or more
    :class:`pcrawl.Request` objects; the runtime schedules those requests
    independently.
    """

    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    route: str = ""
    payload: dict[str, Any] = field(default_factory=dict)
    # Reserved for queue_order="priority"; FIFO is the default queue policy.
    priority: int = 0
    retries: int = 0
    max_retries: int | None = None
    created_at: float = field(default_factory=time.time)
    # Skips TASK_DEDUP filtering on queue put, like Request.dont_filter.
    dont_filter: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in _TASK_FIELDS}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Task:
        return cls(
            **{name: _TASK_COERCERS[name](data.get(name)) for name in _TASK_FIELDS}
        )
