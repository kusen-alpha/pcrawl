from __future__ import annotations

import asyncio
import bisect
import logging
import os
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from typing import Any, Protocol, TypeVar, cast

from .exceptions import ConfigError
from .http import Request
from .settings import Settings
from .task import Task
from .utils import request_fingerprint, task_fingerprint

logger = logging.getLogger("pcrawl.queue")


def _validate_order(order: str) -> str:
    if order not in ("fifo", "priority"):
        raise ConfigError(f"unknown queue order: {order!r}")
    return order


def _route_matches(route: str, routes: set[str] | None) -> bool:
    return routes is None or not routes or route in routes


def _dedup_trim(dedup: Any, capacity: int, now: float) -> None:
    if capacity <= 0 or len(dedup) <= capacity:
        return
    for key, expires in list(dedup.items()):
        if expires and expires <= now:
            dedup.pop(key, None)
    overflow = len(dedup) - capacity
    if overflow > 0:
        for key in list(dedup.keys())[:overflow]:
            dedup.pop(key, None)


def _dedup_accept(
    dedup: Any,
    fingerprint: str,
    ttl: float,
    capacity: int,
    *,
    now: float | None = None,
) -> bool:
    now = time.time() if now is None else now
    expires = dedup.get(fingerprint)
    if expires is not None:
        if expires == 0 or expires > now:
            return False
        dedup.pop(fingerprint, None)
    dedup[fingerprint] = 0 if ttl <= 0 else now + ttl
    _dedup_trim(dedup, capacity, now)
    return True


def _task_dedup_accept(
    dedup: Any,
    task: Task,
    ttl: float,
    capacity: int,
    now: float,
) -> bool:
    if ttl <= 0 or task.dont_filter:
        return True
    return _dedup_accept(dedup, task_fingerprint(task), ttl, capacity, now=now)


class TaskQueue(ABC):
    @abstractmethod
    async def open(self) -> None:
        ...

    @abstractmethod
    async def close(self) -> None:
        ...

    @abstractmethod
    async def put(self, task: Task) -> bool:
        """Queue a task; return ``False`` when it is a duplicate."""

    @abstractmethod
    async def claim(self, routes: set[str] | None = None, timeout: float = 0.0) -> Task | None:
        ...

    @abstractmethod
    async def ack(self, task: Task) -> None:
        ...

    @abstractmethod
    async def nack(self, task: Task, delay: float = 0.0) -> None:
        ...

    @abstractmethod
    async def heartbeat(self, task_ids: Iterable[str]) -> None:
        """Extend the in-flight deadline of claimed tasks."""

    @abstractmethod
    async def size(self) -> int:
        ...


class RequestQueue(ABC):
    @abstractmethod
    async def open(self) -> None:
        ...

    @abstractmethod
    async def close(self) -> None:
        ...

    @abstractmethod
    async def put(self, request: Request, *, skip_dedup: bool = False) -> bool:
        """Queue a request; return ``False`` when it is a duplicate."""

    @abstractmethod
    async def claim(
        self,
        routes: set[str] | None = None,
        timeout: float = 0.0,
    ) -> Request | None:
        ...

    @abstractmethod
    async def ack(self, request: Request) -> None:
        ...

    @abstractmethod
    async def nack(self, request: Request, delay: float = 0.0) -> None:
        ...

    @abstractmethod
    async def heartbeat(self, request_ids: Iterable[str]) -> None:
        """Extend the in-flight deadline of claimed requests."""

    @abstractmethod
    async def size(self) -> int:
        ...

    async def ready_size(self) -> int:
        """Depth of work that has not been claimed yet.

        Backpressure uses this instead of :meth:`size` so a worker waiting
        for room never counts the claims of busy siblings (or its own
        in-flight work) as pressure.
        """

        return await self.size()

    async def claimed_count(self) -> int:
        """Monotonic count of successful claims.

        Backpressure treats an unchanged count as "nobody is draining" and
        resumes producing; built-in queues track it, custom queues that
        return a constant simply never pause producers.
        """

        return 0


class _OrderedStore:
    """Ordering, delayed retry and route filtering over list-like storage.

    Memory queues keep live objects; shared-memory queues keep JSON dicts.
    Callers provide accessors so the same ordering logic serves both.
    """

    def __init__(
        self,
        *,
        ready: Any,
        delayed: Any,
        lock: Any,
        order: str,
        poll_interval: float,
        clock: Callable[[], float],
        id_of: Callable[[Any], str],
        route_of: Callable[[Any], str],
        priority_of: Callable[[Any], int],
    ) -> None:
        self._ready = ready
        self._delayed = delayed
        self._lock = lock
        self._order = _validate_order(order)
        self._poll_interval = poll_interval
        self._clock = clock
        self._id_of = id_of
        self._route_of = route_of
        self._priority_of = priority_of
        # Priority queues stay sorted on insert so a claim is one pop and the
        # cost never scans the whole ready table. Insert order breaks ties.
        self._sorted = self._order == "priority"

    def _sort_key(self, item: Any) -> int:
        return -self._priority_of(item)

    def _promote_locked(self, now: float) -> None:
        if not self._delayed:
            return
        # Slice reads/writes keep shared-memory queues to one IPC call each.
        entries = self._delayed[:]
        due = [entry for entry in entries if entry["due"] <= now]
        if not due:
            return
        self._delayed[:] = [entry for entry in entries if entry["due"] > now]
        for entry in due:
            self._append_locked(entry["data"])

    def _take_locked(self, routes: set[str] | None) -> Any | None:
        self._promote_locked(self._clock())
        if not routes and (self._order == "fifo" or self._sorted):
            # Fast path: one IPC pop instead of copying the whole ready table,
            # which keeps claim cost independent of queue depth.
            try:
                return self._ready.pop(0)
            except IndexError:
                return None
        snapshot = self._ready[:]
        best_index = None
        best_key = None
        for index, item in enumerate(snapshot):
            if not _route_matches(self._route_of(item), routes):
                continue
            if self._order == "fifo":
                best_index = index
                break
            key = (self._priority_of(item), -index)
            if best_key is None or key > best_key:
                best_index = index
                best_key = key
        if best_index is None:
            return None
        return self._ready.pop(best_index)

    def _append_locked(self, item: Any) -> None:
        if self._sorted:
            # insert_right keeps FIFO order among equal priorities and is a
            # single proxy call on shared-memory lists.
            bisect.insort(self._ready, item, key=self._sort_key)
        else:
            self._ready.append(item)

    def _append_delayed_locked(self, item: Any, delay: float) -> None:
        self._delayed.append({"due": self._clock() + delay, "data": item})

    def _size_locked(self) -> int:
        self._promote_locked(self._clock())
        return len(self._ready) + len(self._delayed)


class _InflightStore:
    """Claim bookkeeping over the shared ``Manager`` dicts.

    A claim moves to ``processing``; ``deadline`` gives it a lease that a
    heartbeat extends and ``owners`` records the claiming worker so a crashed
    owner's work can be requeued immediately instead of waiting for the
    timeout. Every method runs under the owning queue's lock.
    """

    def __init__(
        self,
        *,
        processing: Any,
        deadline: Any,
        owners: Any,
        inflight_timeout: float,
        label: str,
    ) -> None:
        self.processing = processing
        self.deadline = deadline
        self.owners = owners
        self.inflight_timeout = max(0.0, float(inflight_timeout))
        self.label = label
        self.owner = ""
        self._last_housekeeping = 0.0
        self._housekeeping_interval = min(
            1.0, max(0.05, self.inflight_timeout / 4)
        )

    def register_locked(self, item_id: str, raw: dict[str, Any], now: float) -> None:
        self.processing[item_id] = raw
        if self.owner:
            self.owners[item_id] = self.owner
        if self.inflight_timeout > 0:
            self.deadline[item_id] = now + self.inflight_timeout

    def forget_locked(self, item_id: str) -> None:
        self.processing.pop(item_id, None)
        self.deadline.pop(item_id, None)
        self.owners.pop(item_id, None)

    def pop_locked(self, item_id: str, fallback: dict[str, Any]) -> dict[str, Any]:
        raw = self.processing.pop(item_id, None)
        self.deadline.pop(item_id, None)
        self.owners.pop(item_id, None)
        return fallback if raw is None else raw

    def housekeeping_locked(
        self, now: float, requeue: Callable[[dict[str, Any]], None]
    ) -> None:
        if now - self._last_housekeeping < self._housekeeping_interval:
            return
        self._last_housekeeping = now
        if self.inflight_timeout <= 0:
            return
        for item_id, due in list(self.deadline.items()):
            if due > now:
                continue
            raw = self.processing.pop(item_id, None)
            self.deadline.pop(item_id, None)
            self.owners.pop(item_id, None)
            if raw is not None:
                logger.warning(
                    "requeued %s %s after in-flight timeout", self.label, item_id
                )
                requeue(raw)

    def heartbeat_locked(self, item_ids: Iterable[str], now: float) -> None:
        if self.inflight_timeout <= 0:
            return
        for item_id in item_ids:
            if item_id in self.deadline:
                self.deadline[item_id] = now + self.inflight_timeout

    def requeue_owned_locked(
        self, owner: str, requeue: Callable[[dict[str, Any]], None]
    ) -> int:
        if not owner:
            return 0
        count = 0
        for item_id in list(self.processing.keys()):
            if self.owners.get(item_id) != owner:
                continue
            raw = self.processing.pop(item_id, None)
            self.deadline.pop(item_id, None)
            self.owners.pop(item_id, None)
            if raw is not None:
                requeue(raw)
                count += 1
        if count:
            logger.warning(
                "requeued %s %s(s) owned by crashed worker %s",
                count,
                self.label,
                owner,
            )
        return count

    def size(self) -> int:
        return len(self.processing)


class _SharedQueue(Protocol):
    _lock: Any
    _inflight: _InflightStore
    _poll_interval: float

    def _take_locked(self, routes: set[str] | None) -> Any | None:
        ...

    def _append_locked(self, item: Any) -> None:
        ...

    def _note_claim_locked(self) -> None:
        ...


_T = TypeVar("_T")


async def _claim_shared(
    queue: _SharedQueue,
    routes: set[str] | None,
    timeout: float,
    rebuild: Callable[[dict[str, Any]], _T],
) -> _T | None:
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        with queue._lock:
            now = time.time()
            queue._inflight.housekeeping_locked(now, queue._append_locked)
            raw = queue._take_locked(routes)
            if raw is not None:
                queue._inflight.register_locked(_raw_id(raw), raw, now)
                queue._note_claim_locked()
                return rebuild(raw)
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(
            min(queue._poll_interval, max(0.001, deadline - time.monotonic()))
        )


def _task_route(task: Task) -> str:
    return task.route


def _task_priority(task: Task) -> int:
    return int(task.priority)


def _raw_route(raw: dict[str, Any]) -> str:
    return str(raw.get("route") or "")


def _raw_priority(raw: dict[str, Any]) -> int:
    return int(raw.get("priority") or 0)


def _raw_id(raw: dict[str, Any]) -> str:
    return str(raw.get("id") or "")


class MemoryTaskQueue(_OrderedStore, TaskQueue):
    """Thread-safe in-process task queue with FIFO or priority ordering.

    Claimed tasks are removed. Share it between threads safely: each worker
    runs its own event loop and waiting claims are woken by ``put``/``nack``.
    """

    def __init__(
        self,
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 0.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        condition = threading.Condition()
        super().__init__(
            ready=[],
            delayed=[],
            lock=condition,
            order=order,
            poll_interval=poll_interval,
            clock=time.monotonic,
            id_of=lambda task: task.id,
            route_of=_task_route,
            priority_of=_task_priority,
        )
        self._condition = condition
        self._dedup: dict[str, float] = {}
        self._dedup_ttl = max(0.0, float(dedup_ttl))
        self._dedup_capacity = max(0, int(dedup_capacity))

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def put(self, task: Task) -> bool:
        with self._condition:
            if not _task_dedup_accept(
                self._dedup,
                task,
                self._dedup_ttl,
                self._dedup_capacity,
                time.monotonic(),
            ):
                return False
            self._append_locked(task)
            self._condition.notify_all()
            return True

    def _claim_blocking(self, routes: set[str] | None, deadline: float) -> Task | None:
        with self._condition:
            while True:
                task = self._take_locked(routes)
                if task is not None:
                    return cast(Task, task)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._condition.wait(remaining)

    async def claim(self, routes: set[str] | None = None, timeout: float = 0.0) -> Task | None:
        if timeout <= 0:
            with self._condition:
                return self._take_locked(routes)
        return await asyncio.to_thread(
            self._claim_blocking, routes, time.monotonic() + timeout
        )

    async def ack(self, task: Task) -> None:
        return None

    async def nack(self, task: Task, delay: float = 0.0) -> None:
        with self._condition:
            if delay > 0:
                self._append_delayed_locked(task, delay)
            else:
                self._append_locked(task)
            self._condition.notify_all()

    async def heartbeat(self, task_ids: Iterable[str]) -> None:
        return None

    async def size(self) -> int:
        with self._condition:
            return self._size_locked()


def worker_owner(index: int, pid: int | None = None) -> str:
    """Identity a worker stamps on its claims so the engine can recover them."""
    return f"{os.getpid() if pid is None else pid}:{index}"


class SharedMemoryTaskQueue(_OrderedStore, TaskQueue):
    """``multiprocessing.Manager`` backed queue for local process mode.

    Claimed tasks move to a shared ``processing`` dict with a deadline. A
    heartbeat extends that deadline; when a worker dies its heartbeat stops
    and the expired task is requeued by whichever worker runs housekeeping.
    The engine also calls :meth:`requeue_owner` as soon as it observes a crash
    so a known-dead worker's work does not wait for the full timeout.
    """

    def __init__(
        self,
        tasks: Any,
        lock: Any,
        poll_interval: float = 0.05,
        order: str = "fifo",
        delayed: Any = None,
        processing: Any = None,
        deadline: Any = None,
        owners: Any = None,
        inflight_timeout: float = 0.0,
        dedup: Any = None,
        dedup_ttl: float = 0.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        super().__init__(
            ready=tasks,
            delayed=delayed if delayed is not None else [],
            lock=lock,
            order=order,
            poll_interval=poll_interval,
            clock=time.time,
            id_of=_raw_id,
            route_of=_raw_route,
            priority_of=_raw_priority,
        )
        self._inflight = _InflightStore(
            processing=processing if processing is not None else {},
            deadline=deadline if deadline is not None else {},
            owners=owners if owners is not None else {},
            inflight_timeout=inflight_timeout,
            label="task",
        )
        self._dedup = dedup if dedup is not None else {}
        self._dedup_ttl = max(0.0, float(dedup_ttl))
        self._dedup_capacity = max(0, int(dedup_capacity))
        self._claims = [0]

    def _note_claim_locked(self) -> None:
        self._claims[0] += 1

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def bind_owner(self, owner: str) -> None:
        """Stamp this worker's identity on claims for crash recovery."""
        self._inflight.owner = owner

    async def put(self, task: Task) -> bool:
        with self._lock:
            if not _task_dedup_accept(
                self._dedup,
                task,
                self._dedup_ttl,
                self._dedup_capacity,
                time.time(),
            ):
                return False
            self._append_locked(task.to_dict())
            return True

    async def claim(self, routes: set[str] | None = None, timeout: float = 0.0) -> Task | None:
        return await _claim_shared(self, routes, timeout, Task.from_dict)

    async def ack(self, task: Task) -> None:
        with self._lock:
            self._inflight.forget_locked(task.id)

    async def nack(self, task: Task, delay: float = 0.0) -> None:
        with self._lock:
            raw = self._inflight.pop_locked(task.id, task.to_dict())
            if delay > 0:
                self._append_delayed_locked(raw, delay)
            else:
                self._append_locked(raw)

    async def heartbeat(self, task_ids: Iterable[str]) -> None:
        if self._inflight.inflight_timeout <= 0:
            return
        now = time.time()
        with self._lock:
            self._inflight.heartbeat_locked(task_ids, now)

    async def requeue_owner(self, owner: str) -> int:
        """Return every claim stamped by ``owner`` to the ready queue."""
        with self._lock:
            return self._inflight.requeue_owned_locked(owner, self._append_locked)

    async def size(self) -> int:
        with self._lock:
            # In-flight work belongs to unfinished work: another worker may
            # still need to recover it, so the crawl is not done yet.
            return self._size_locked() + self._inflight.size()


class MemoryRequestQueue(_OrderedStore, RequestQueue):
    """In-process request queue with dedup, priority/FIFO and delayed retry."""

    def __init__(
        self,
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 86400.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        condition = threading.Condition()
        super().__init__(
            ready=[],
            delayed=[],
            lock=condition,
            order=order,
            poll_interval=poll_interval,
            clock=time.monotonic,
            id_of=lambda request: request.id,
            route_of=lambda request: request.route,
            priority_of=lambda request: int(request.priority),
        )
        self._condition = condition
        self._dedup: dict[str, float] = {}
        self._dedup_ttl = max(0.0, float(dedup_ttl))
        self._dedup_capacity = max(0, int(dedup_capacity))
        self._claims = [0]

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def put(self, request: Request, *, skip_dedup: bool = False) -> bool:
        with self._condition:
            if not skip_dedup and not request.dont_filter and not _dedup_accept(
                self._dedup,
                request_fingerprint(request),
                self._dedup_ttl,
                self._dedup_capacity,
            ):
                return False
            self._append_locked(request)
            self._condition.notify_all()
            return True

    def _claim_blocking(
        self, routes: set[str] | None, deadline: float
    ) -> Request | None:
        with self._condition:
            while True:
                request = self._take_locked(routes)
                if request is not None:
                    return cast(Request, request)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._condition.wait(remaining)

    async def claim(
        self,
        routes: set[str] | None = None,
        timeout: float = 0.0,
    ) -> Request | None:
        if timeout <= 0:
            with self._condition:
                request = cast("Request | None", self._take_locked(routes))
                if request is not None:
                    self._claims[0] += 1
                return request
        request = cast(
            "Request | None",
            await asyncio.to_thread(
                self._claim_blocking, routes, time.monotonic() + timeout
            ),
        )
        if request is not None:
            with self._condition:
                self._claims[0] += 1
        return request

    async def ack(self, request: Request) -> None:
        return None

    async def nack(self, request: Request, delay: float = 0.0) -> None:
        with self._condition:
            if delay > 0:
                self._append_delayed_locked(request, delay)
            else:
                self._append_locked(request)
            self._condition.notify_all()

    async def heartbeat(self, request_ids: Iterable[str]) -> None:
        return None

    async def size(self) -> int:
        with self._condition:
            return self._size_locked()

    async def ready_size(self) -> int:
        with self._condition:
            return self._size_locked()

    async def claimed_count(self) -> int:
        with self._condition:
            return self._claims[0]


class SharedMemoryRequestQueue(_OrderedStore, RequestQueue):
    """Manager-backed request queue for local process mode.

    Mirrors :class:`SharedMemoryTaskQueue` and adds a shared dedup table.
    """

    def __init__(
        self,
        requests: Any,
        lock: Any,
        dedup: Any,
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 86400.0,
        dedup_capacity: int = 1_000_000,
        delayed: Any = None,
        processing: Any = None,
        deadline: Any = None,
        owners: Any = None,
        claims: Any = None,
        inflight_timeout: float = 0.0,
    ) -> None:
        super().__init__(
            ready=requests,
            delayed=delayed if delayed is not None else [],
            lock=lock,
            order=order,
            poll_interval=poll_interval,
            clock=time.time,
            id_of=_raw_id,
            route_of=_raw_route,
            priority_of=_raw_priority,
        )
        self._dedup = dedup
        self._dedup_ttl = max(0.0, float(dedup_ttl))
        self._dedup_capacity = max(0, int(dedup_capacity))
        self._inflight = _InflightStore(
            processing=processing if processing is not None else {},
            deadline=deadline if deadline is not None else {},
            owners=owners if owners is not None else {},
            inflight_timeout=inflight_timeout,
            label="request",
        )
        self._claims = claims if claims is not None else [0]

    def _note_claim_locked(self) -> None:
        self._claims[0] = int(self._claims[0]) + 1

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def bind_owner(self, owner: str) -> None:
        """Stamp this worker's identity on claims for crash recovery."""
        self._inflight.owner = owner

    async def put(self, request: Request, *, skip_dedup: bool = False) -> bool:
        raw = request.to_dict()
        with self._lock:
            if not skip_dedup and not request.dont_filter and not _dedup_accept(
                self._dedup,
                request_fingerprint(request),
                self._dedup_ttl,
                self._dedup_capacity,
            ):
                return False
            self._append_locked(raw)
            return True

    async def claim(
        self,
        routes: set[str] | None = None,
        timeout: float = 0.0,
    ) -> Request | None:
        return await _claim_shared(self, routes, timeout, Request.from_dict)

    async def ack(self, request: Request) -> None:
        with self._lock:
            self._inflight.forget_locked(request.id)

    async def nack(self, request: Request, delay: float = 0.0) -> None:
        with self._lock:
            raw = self._inflight.pop_locked(request.id, request.to_dict())
            if delay > 0:
                self._append_delayed_locked(raw, delay)
            else:
                self._append_locked(raw)

    async def heartbeat(self, request_ids: Iterable[str]) -> None:
        if self._inflight.inflight_timeout <= 0:
            return
        now = time.time()
        with self._lock:
            self._inflight.heartbeat_locked(request_ids, now)

    async def requeue_owner(self, owner: str) -> int:
        """Return every claim stamped by ``owner`` to the ready queue."""
        with self._lock:
            return self._inflight.requeue_owned_locked(owner, self._append_locked)

    async def size(self) -> int:
        with self._lock:
            return self._size_locked() + self._inflight.size()

    async def ready_size(self) -> int:
        with self._lock:
            return self._size_locked()

    async def claimed_count(self) -> int:
        return int(self._claims[0])


def make_request_queue(
    settings: Settings,
    shared: RequestQueue | None = None,
) -> RequestQueue:
    if shared is not None:
        return shared
    return MemoryRequestQueue(
        poll_interval=min(0.05, settings.claim_poll_interval),
        order=settings.queue_order,
        dedup_ttl=settings.request_dedup_ttl,
        dedup_capacity=settings.request_dedup_capacity,
    )


def shared_task_queue_config(task_queue: SharedMemoryTaskQueue) -> dict[str, Any]:
    return {
        "kind": "shared",
        "tasks": task_queue._ready,
        "delayed": task_queue._delayed,
        "lock": task_queue._lock,
        "processing": task_queue._inflight.processing,
        "deadline": task_queue._inflight.deadline,
        "owners": task_queue._inflight.owners,
        "order": task_queue._order,
        "poll_interval": task_queue._poll_interval,
        "inflight_timeout": task_queue._inflight.inflight_timeout,
        "dedup": task_queue._dedup,
        "dedup_ttl": task_queue._dedup_ttl,
        "dedup_capacity": task_queue._dedup_capacity,
    }


def shared_request_queue_config(queue: SharedMemoryRequestQueue) -> dict[str, Any]:
    return {
        "kind": "shared",
        "requests": queue._ready,
        "delayed": queue._delayed,
        "lock": queue._lock,
        "dedup": queue._dedup,
        "processing": queue._inflight.processing,
        "deadline": queue._inflight.deadline,
        "owners": queue._inflight.owners,
        "claims": queue._claims,
        "order": queue._order,
        "poll_interval": queue._poll_interval,
        "dedup_ttl": queue._dedup_ttl,
        "dedup_capacity": queue._dedup_capacity,
        "inflight_timeout": queue._inflight.inflight_timeout,
    }


def task_queue_from_config(config: dict[str, Any]) -> TaskQueue:
    kind = config.get("kind")
    if kind == "shared":
        return SharedMemoryTaskQueue(
            config["tasks"],
            config["lock"],
            order=config.get("order", "fifo"),
            delayed=config.get("delayed"),
            processing=config.get("processing"),
            deadline=config.get("deadline"),
            owners=config.get("owners"),
            poll_interval=config.get("poll_interval", 0.05),
            inflight_timeout=config.get("inflight_timeout", 0.0),
            dedup=config.get("dedup"),
            dedup_ttl=config.get("dedup_ttl", 0.0),
            dedup_capacity=config.get("dedup_capacity", 1_000_000),
        )
    raise ConfigError(f"unknown process queue config: {kind!r}")


def request_queue_from_config(config: dict[str, Any]) -> RequestQueue:
    kind = config.get("kind")
    if kind == "shared":
        return SharedMemoryRequestQueue(
            config["requests"],
            config["lock"],
            config["dedup"],
            order=config.get("order", "fifo"),
            dedup_ttl=config.get("dedup_ttl", 86400.0),
            dedup_capacity=config.get("dedup_capacity", 1_000_000),
            delayed=config.get("delayed"),
            processing=config.get("processing"),
            deadline=config.get("deadline"),
            owners=config.get("owners"),
            claims=config.get("claims"),
            poll_interval=config.get("poll_interval", 0.05),
            inflight_timeout=config.get("inflight_timeout", 0.0),
        )
    raise ConfigError(f"unknown process request queue config: {kind!r}")


def ensure_tasks(results: Iterable[Any]) -> list[Task]:
    tasks: list[Task] = []
    for result in results:
        if isinstance(result, Task):
            tasks.append(result)
        else:
            raise TypeError(f"start_tasks must yield Task objects, got {type(result)!r}")
    return tasks
