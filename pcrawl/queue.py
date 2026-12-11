"""Order-preserving task and request queues.

Two axes vary independently: where the state lives (plain Python containers
or ``multiprocessing.Manager`` proxies) and what is queued (Task or Request).
A shared core implements ordering, delayed retry, route filtering and dedup
bookkeeping, and the four public queue classes bind it to one item type and
one storage kind.
"""

from __future__ import annotations

import asyncio
import bisect
import logging
import os
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.managers import SyncManager
from typing import Any, Generic, TypeVar

from .exceptions import ConfigError
from .http import Request
from .settings import Settings
from .task import Task
from .utils import request_fingerprint, task_fingerprint

logger = logging.getLogger("pcrawl.queue")

_T = TypeVar("_T")


def _validate_order(order: str) -> str:
    if order not in ("fifo", "priority"):
        raise ConfigError(f"unknown queue order: {order!r}")
    return order


def _due_key(entry: tuple[float, int, Any]) -> tuple[float, int]:
    return (entry[0], entry[1])


def _item_id(item: Any) -> str:
    return str(item["id"]) if isinstance(item, dict) else str(item.id)


_SHARED_MANAGERS: dict[Any, Any] = {}


def _manager_for(handle: Any) -> Any | None:
    """The Manager a proxy belongs to, reconnecting inside spawned children.

    A proxy unpickled in a worker carries no ``_manager``, only its token
    (with the server address) and authkey, so new shared containers must
    reconnect to the parent's server before creating them.
    """

    manager = getattr(handle, "_manager", None)
    if manager is not None:
        return manager
    token = getattr(handle, "_token", None)
    address = getattr(token, "address", None)
    if address is None:
        return None
    manager = _SHARED_MANAGERS.get(address)
    if manager is None:
        manager = SyncManager(address=address, authkey=getattr(handle, "_authkey", None))
        manager.connect()
        _SHARED_MANAGERS[address] = manager
    return manager


class _Dedup:
    """Fingerprint table with one insertion-ordered trimmer for TTL and capacity.

    ``order`` records ``(expiry, fingerprint)`` on every accept, so capacity
    pressure evicts the oldest fingerprint without scanning the table.  A
    stale order row never removes a newer re-accept: the expiry is matched
    exactly, and a re-accept always carries a later one.
    """

    def __init__(self, membership: dict[str, float], order: Any) -> None:
        self.membership = membership
        self.order = order

    def accept(self, fingerprint: str, ttl: float, capacity: int, now: float) -> bool:
        expires = self.membership.get(fingerprint)
        if expires is not None:
            if expires == 0 or expires > now:
                return False
            self.membership.pop(fingerprint, None)
        new_expiry = 0.0 if ttl <= 0 else now + ttl
        self.membership[fingerprint] = new_expiry
        self.order.append([new_expiry, fingerprint])
        if capacity > 0:
            self._trim(capacity)
        return True

    def _trim(self, capacity: int) -> None:
        order = self.order
        while len(self.membership) > capacity and order:
            if isinstance(order, deque):
                expiry, fingerprint = order.popleft()
            else:
                expiry, fingerprint = order.pop(0)
            if self.membership.get(fingerprint) == expiry:
                self.membership.pop(fingerprint, None)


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

    async def ready_size(self) -> int:
        """Depth of tasks that have not been claimed yet.

        The seed high-watermark uses this instead of :meth:`size` so tasks
        already claimed by workers do not throttle task discovery.
        """

        return await self.size()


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


class _ReadyBuckets(Generic[_T]):
    """Ready items bucketed by route.

    A claim compares the head of every eligible bucket, so its cost follows
    the number of routes rather than the queue depth.  Entries are
    ``(seq, item)`` where ``seq`` is a queue-wide insertion counter: it keeps
    FIFO order across buckets and breaks priority ties by arrival order.
    """

    def __init__(
        self,
        buckets: dict[str, list[Any]],
        *,
        order: str,
        route_of: Callable[[_T], str],
        priority_of: Callable[[_T], int],
        list_factory: Callable[[], list[Any]] | None = None,
    ) -> None:
        self.buckets = buckets
        self._new_list = list_factory or list
        self._priority = order == "priority"
        self._route_of = route_of
        self._priority_of = priority_of

    def append_locked(self, seq: int, item: _T) -> None:
        route = self._route_of(item)
        bucket = self.buckets.get(route)
        if bucket is None:
            # The factory keeps nested lists in the same Manager; re-fetch so
            # the append lands on the shared proxy, never a local copy.
            self.buckets[route] = self._new_list()
            bucket = self.buckets[route]
        if self._priority:
            bisect.insort(
                bucket,
                (seq, item),
                key=lambda entry: (-self._priority_of(entry[1]), entry[0]),
            )
        else:
            bucket.append((seq, item))

    def pop_head(self, routes: set[str] | None) -> _T | None:
        names = list(routes) if routes else list(self.buckets.keys())
        best_key: tuple[int, int] | None = None
        best_route: str | None = None
        best_entry: tuple[int, _T] | None = None
        for route in names:
            bucket = self.buckets.get(route)
            if bucket is None:
                continue
            try:
                entry = bucket[0]
            except IndexError:
                del self.buckets[route]
                continue
            key = (
                (-self._priority_of(entry[1]), entry[0])
                if self._priority
                else (0, entry[0])
            )
            if best_key is None or key < best_key:
                best_key = key
                best_route = route
                best_entry = entry
        if best_route is None or best_entry is None:
            return None
        bucket = self.buckets[best_route]
        bucket.pop(0)
        if not bucket:
            del self.buckets[best_route]
        return best_entry[1]

    def size(self) -> int:
        return sum(len(bucket) for bucket in self.buckets.values())


class _Delayed(Generic[_T]):
    """Retry list kept sorted by due time.

    Reads touch only the earliest entry, so promoting due work never copies
    or scans the whole list.  Entries are ``(due, seq, item)``.
    """

    def __init__(self, entries: list[Any]) -> None:
        self.entries = entries

    def push_locked(self, due: float, seq: int, item: _T) -> None:
        entry = (due, seq, item)
        entries = self.entries
        if isinstance(entries, list):
            bisect.insort(entries, entry, key=_due_key)
            return
        # Shared list proxy: bisect locally over a snapshot, then one insert.
        index = bisect.bisect(list(entries), entry, key=_due_key)
        entries.insert(index, entry)

    def due_locked(self, now: float) -> list[tuple[float, int, _T]]:
        entries = self.entries
        due: list[tuple[float, int, _T]] = []
        while entries:
            try:
                head = entries[0]
            except IndexError:
                break
            if head[0] > now:
                break
            entries.pop(0)
            due.append(head)
        return due

    def size(self) -> int:
        return len(self.entries)


class _Inflight:
    """Claim records shared across workers.

    One record per id — ``{"owner", "deadline", "data"}`` — so registering a
    claim is a single dict write and housekeeping, heartbeat and ownership
    recovery each touch one table instead of three parallel ones.
    """

    def __init__(
        self,
        records: dict[str, dict[str, Any]],
        *,
        inflight_timeout: float,
        label: str,
    ) -> None:
        self.records = records
        self.inflight_timeout = max(0.0, float(inflight_timeout))
        self.label = label
        self.owner = ""
        self._last_housekeeping = 0.0
        self._housekeeping_interval = min(1.0, max(0.05, self.inflight_timeout / 4))

    def register_locked(self, item_id: str, now: float, data: dict[str, Any]) -> None:
        deadline = now + self.inflight_timeout if self.inflight_timeout > 0 else None
        self.records[item_id] = {"owner": self.owner, "deadline": deadline, "data": data}

    def forget_locked(self, item_id: str) -> None:
        self.records.pop(item_id, None)

    def pop_locked(
        self, item_id: str, fallback: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        record = self.records.pop(item_id, None)
        return fallback if record is None else record["data"]

    def housekeeping_locked(self, now: float, requeue: Callable[[dict[str, Any]], None]) -> None:
        if now - self._last_housekeeping < self._housekeeping_interval:
            return
        self._last_housekeeping = now
        if self.inflight_timeout <= 0:
            return
        for item_id, record in list(self.records.items()):
            deadline = record.get("deadline")
            if deadline is None or deadline > now:
                continue
            self.records.pop(item_id, None)
            logger.warning("requeued %s %s after in-flight timeout", self.label, item_id)
            requeue(record["data"])

    def heartbeat_locked(self, item_ids: Iterable[str], now: float) -> None:
        if self.inflight_timeout <= 0:
            return
        for item_id in item_ids:
            record = self.records.get(item_id)
            if record is None or record.get("deadline") is None:
                continue
            self.records[item_id] = {**record, "deadline": now + self.inflight_timeout}

    def requeue_owned_locked(self, owner: str, requeue: Callable[[dict[str, Any]], None]) -> int:
        if not owner:
            return 0
        count = 0
        for item_id, record in list(self.records.items()):
            if record.get("owner") != owner:
                continue
            self.records.pop(item_id, None)
            requeue(record["data"])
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
        return len(self.records)


class _QueueCore(Generic[_T]):
    """Ordering, delayed retry and dedup over either storage adapter.

    ``ready`` is a route→bucket mapping, ``delayed`` a due-sorted list,
    ``ledger`` a one-cell list holding the insertion counter, and
    ``dedup``/``dedup_order`` the shared fingerprint table and its eviction
    journal.  Locking is the caller's: every method suffixed ``_locked``
    assumes the queue lock is held.
    """

    def __init__(
        self,
        *,
        ready: dict[str, list[Any]],
        delayed: list[Any],
        ledger: list[int],
        lock: Any,
        order: str,
        poll_interval: float,
        clock: Callable[[], float],
        route_of: Callable[[_T], str],
        priority_of: Callable[[_T], int],
        dedup: dict[str, float],
        dedup_order: Any,
        dedup_ttl: float,
        dedup_capacity: int,
        list_factory: Callable[[], list[Any]] | None = None,
    ) -> None:
        self._lock = lock
        self._ledger = ledger
        self._order = _validate_order(order)
        self._poll_interval = poll_interval
        self._clock = clock
        self._buckets = _ReadyBuckets(
            ready,
            order=self._order,
            route_of=route_of,
            priority_of=priority_of,
            list_factory=list_factory,
        )
        self._delayed: _Delayed[_T] = _Delayed(delayed)
        self._dedup = _Dedup(dedup, dedup_order)
        self._dedup_ttl = max(0.0, float(dedup_ttl))
        self._dedup_capacity = max(0, int(dedup_capacity))

    @property
    def _ready_map(self) -> dict[str, list[Any]]:
        return self._buckets.buckets

    @property
    def _delayed_list(self) -> list[Any]:
        return self._delayed.entries

    def _next_seq_locked(self) -> int:
        ledger = self._ledger
        ledger[0] = int(ledger[0]) + 1
        return int(ledger[0])

    def _admit_fingerprint_locked(self, fingerprint: str, now: float) -> bool:
        return self._dedup.accept(fingerprint, self._dedup_ttl, self._dedup_capacity, now)

    def _append_locked(self, item: _T) -> None:
        self._buckets.append_locked(self._next_seq_locked(), item)

    def _retry_locked(self, item: _T, delay: float) -> None:
        seq = self._next_seq_locked()
        if delay > 0:
            self._delayed.push_locked(self._clock() + delay, seq, item)
        else:
            self._buckets.append_locked(seq, item)

    def _take_locked(self, routes: set[str] | None) -> _T | None:
        for _, seq, item in self._delayed.due_locked(self._clock()):
            self._buckets.append_locked(seq, item)
        return self._buckets.pop_head(routes)

    def _size_locked(self) -> int:
        return self._buckets.size() + self._delayed.size()


class _MemoryQueue(_QueueCore[_T]):
    """Plain-container storage: claims wake through a ``Condition``.

    Blocking claim waits run on a dedicated single thread so a worker never
    parks the event loop's default executor while another worker drains.
    """

    def __init__(
        self,
        *,
        order: str,
        poll_interval: float,
        route_of: Callable[[_T], str],
        priority_of: Callable[[_T], int],
        dedup_ttl: float,
        dedup_capacity: int,
    ) -> None:
        condition = threading.Condition()
        super().__init__(
            ready={},
            delayed=[],
            ledger=[0],
            lock=condition,
            order=order,
            poll_interval=poll_interval,
            clock=time.monotonic,
            route_of=route_of,
            priority_of=priority_of,
            dedup={},
            dedup_order=deque(),
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
        )
        self._condition = condition
        self._claim_executor: ThreadPoolExecutor | None = None

    def _claim_executor_for(self) -> ThreadPoolExecutor:
        if self._claim_executor is None:
            self._claim_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="pcrawl-claim"
            )
        return self._claim_executor

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        executor, self._claim_executor = self._claim_executor, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)

    def _claim_blocking(self, routes: set[str] | None, deadline: float) -> _T | None:
        with self._condition:
            while True:
                item = self._take_locked(routes)
                if item is not None:
                    return item
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._condition.wait(remaining)

    async def _claim(self, routes: set[str] | None, timeout: float) -> _T | None:
        if timeout <= 0:
            with self._condition:
                return self._take_locked(routes)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._claim_executor_for(),
            self._claim_blocking,
            routes,
            time.monotonic() + timeout,
        )

    async def ack(self, item: _T) -> None:
        return None

    async def nack(self, item: _T, delay: float = 0.0) -> None:
        with self._condition:
            self._retry_locked(item, delay)
            self._condition.notify_all()

    async def heartbeat(self, item_ids: Iterable[str]) -> None:
        return None

    async def size(self) -> int:
        with self._condition:
            return self._size_locked()


class _SharedQueue(_QueueCore[dict[str, Any]]):
    """Manager-proxy storage: claims move into a shared in-flight table.

    A heartbeat extends each claim's deadline; when an owner dies its
    heartbeat stops and the expired claim is requeued by whichever worker
    runs housekeeping.  The engine also calls :meth:`requeue_owner` as soon
    as it observes a crash so a known-dead worker's work does not wait for
    the full timeout.  Rebuilding objects from raw dicts happens outside the
    lock; inside it a claim only pops and registers.
    """

    def __init__(
        self,
        *,
        ready: dict[str, list[Any]],
        delayed: list[Any] | None,
        ledger: list[int] | None,
        lock: Any,
        order: str,
        poll_interval: float,
        route_of: Callable[[dict[str, Any]], str],
        priority_of: Callable[[dict[str, Any]], int],
        inflight: dict[str, dict[str, Any]] | None,
        inflight_timeout: float,
        dedup: dict[str, float] | None,
        dedup_order: Any,
        dedup_ttl: float,
        dedup_capacity: int,
        label: str,
    ) -> None:        # Nested containers must live in the same Manager as the ready map,
        # otherwise a bucket list or journal would be an unshared copy.
        manager = _manager_for(ready)
        if manager is not None:
            list_factory: Callable[[], list[Any]] = manager.list
            delayed = delayed if delayed is not None else manager.list()
            ledger = ledger if ledger is not None else manager.list([0])
            inflight = inflight if inflight is not None else manager.dict()
            dedup = dedup if dedup is not None else manager.dict()
            dedup_order = dedup_order if dedup_order is not None else manager.list()
        else:
            list_factory = list
        super().__init__(
            ready=ready,
            delayed=delayed if delayed is not None else [],
            ledger=ledger if ledger is not None else [0],
            lock=lock,
            order=order,
            poll_interval=poll_interval,
            clock=time.time,
            route_of=route_of,
            priority_of=priority_of,
            dedup=dedup if dedup is not None else {},
            dedup_order=dedup_order,
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
            list_factory=list_factory,
        )
        self._inflight = _Inflight(
            inflight if inflight is not None else {},
            inflight_timeout=inflight_timeout,
            label=label,
        )

    def _note_claim_locked(self) -> None:
        return None

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def bind_owner(self, owner: str) -> None:
        """Stamp this worker's identity on claims for crash recovery."""
        self._inflight.owner = owner

    async def _claim_raw(self, routes: set[str] | None, timeout: float) -> dict[str, Any] | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            raw: dict[str, Any] | None = None
            with self._lock:
                now = time.time()
                self._inflight.housekeeping_locked(now, self._append_locked)
                raw = self._take_locked(routes)
                if raw is not None:
                    self._inflight.register_locked(_item_id(raw), now, raw)
                    self._note_claim_locked()
            if raw is not None:
                return raw
            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(
                min(self._poll_interval, max(0.001, deadline - time.monotonic()))
            )

    async def ack(self, item: Any) -> None:
        with self._lock:
            self._inflight.forget_locked(_item_id(item))

    async def nack(self, item: Any, delay: float = 0.0) -> None:
        with self._lock:
            # Serializing the caller's object is the expensive fallback; only
            # pay for it when the in-flight record is already gone.
            raw = self._inflight.pop_locked(_item_id(item))
            if raw is None:
                raw = item if isinstance(item, dict) else item.to_dict()
            self._retry_locked(raw, delay)

    async def heartbeat(self, item_ids: Iterable[str]) -> None:
        if self._inflight.inflight_timeout <= 0:
            return
        now = time.time()
        with self._lock:
            self._inflight.heartbeat_locked(item_ids, now)

    async def requeue_owner(self, owner: str) -> int:
        """Return every claim stamped by ``owner`` to the ready queue."""
        with self._lock:
            return self._inflight.requeue_owned_locked(owner, self._append_locked)

    async def size(self) -> int:
        with self._lock:
            # In-flight work belongs to unfinished work: another worker may
            # still need to recover it, so the crawl is not done yet.
            return self._size_locked() + self._inflight.size()

    async def ready_size(self) -> int:
        with self._lock:
            return self._size_locked()


def _task_route(task: Task) -> str:
    return task.route


def _task_priority(task: Task) -> int:
    return int(task.priority)


def _request_route(request: Request) -> str:
    return request.route


def _request_priority(request: Request) -> int:
    return int(request.priority)


def _raw_route(raw: dict[str, Any]) -> str:
    return str(raw.get("route") or "")


def _raw_priority(raw: dict[str, Any]) -> int:
    return int(raw.get("priority") or 0)


def worker_owner(index: int, pid: int | None = None) -> str:
    """Identity a worker stamps on its claims so the engine can recover them."""
    return f"{os.getpid() if pid is None else pid}:{index}"


class MemoryTaskQueue(_MemoryQueue[Task], TaskQueue):
    """In-process task queue with FIFO or priority ordering.

    Claimed tasks are removed.  Share it between threads safely: each worker
    runs its own event loop and waiting claims are woken by ``put``/``nack``.
    """

    def __init__(
        self,
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 0.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        super().__init__(
            order=order,
            poll_interval=poll_interval,
            route_of=_task_route,
            priority_of=_task_priority,
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
        )

    async def put(self, task: Task) -> bool:
        with self._condition:
            if (
                self._dedup_ttl > 0
                and not task.dont_filter
                and not self._admit_fingerprint_locked(task_fingerprint(task), time.monotonic())
            ):
                return False
            self._append_locked(task)
            self._condition.notify_all()
            return True

    async def claim(self, routes: set[str] | None = None, timeout: float = 0.0) -> Task | None:
        return await self._claim(routes, timeout)


class SharedMemoryTaskQueue(_SharedQueue, TaskQueue):
    """``multiprocessing.Manager`` backed task queue for local process mode."""

    def __init__(
        self,
        tasks: dict[str, list[Any]],
        lock: Any,
        poll_interval: float = 0.05,
        order: str = "fifo",
        delayed: list[Any] | None = None,
        inflight: dict[str, dict[str, Any]] | None = None,
        inflight_timeout: float = 0.0,
        dedup: dict[str, float] | None = None,
        dedup_order: Any = None,
        seq: list[int] | None = None,
        dedup_ttl: float = 0.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        super().__init__(
            ready=tasks,
            delayed=delayed,
            ledger=seq,
            lock=lock,
            order=order,
            poll_interval=poll_interval,
            route_of=_raw_route,
            priority_of=_raw_priority,
            inflight=inflight,
            inflight_timeout=inflight_timeout,
            dedup=dedup,
            dedup_order=dedup_order,
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
            label="task",
        )

    async def put(self, task: Task) -> bool:
        with self._lock:
            if (
                self._dedup_ttl > 0
                and not task.dont_filter
                and not self._admit_fingerprint_locked(task_fingerprint(task), time.time())
            ):
                return False
            self._append_locked(task.to_dict())
            return True

    async def claim(self, routes: set[str] | None = None, timeout: float = 0.0) -> Task | None:
        raw = await self._claim_raw(routes, timeout)
        return None if raw is None else Task.from_dict(raw)


class MemoryRequestQueue(_MemoryQueue[Request], RequestQueue):
    """In-process request queue with dedup, priority/FIFO and delayed retry."""

    def __init__(
        self,
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 86400.0,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        super().__init__(
            order=order,
            poll_interval=poll_interval,
            route_of=_request_route,
            priority_of=_request_priority,
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
        )
        self._claims = [0]

    async def put(self, request: Request, *, skip_dedup: bool = False) -> bool:
        with self._condition:
            if (
                not skip_dedup
                and not request.dont_filter
                and not self._admit_fingerprint_locked(
                    request_fingerprint(request), time.monotonic()
                )
            ):
                return False
            self._append_locked(request)
            self._condition.notify_all()
            return True

    async def claim(
        self,
        routes: set[str] | None = None,
        timeout: float = 0.0,
    ) -> Request | None:
        request = await self._claim(routes, timeout)
        if request is not None:
            with self._condition:
                self._claims[0] += 1
        return request

    async def ready_size(self) -> int:
        with self._condition:
            return self._size_locked()

    async def claimed_count(self) -> int:
        with self._condition:
            return self._claims[0]


class SharedMemoryRequestQueue(_SharedQueue, RequestQueue):
    """Manager-backed request queue for local process mode.

    Mirrors :class:`SharedMemoryTaskQueue` and adds a shared dedup table.
    """

    def __init__(
        self,
        requests: dict[str, list[Any]],
        lock: Any,
        dedup: dict[str, float],
        poll_interval: float = 0.05,
        order: str = "fifo",
        dedup_ttl: float = 86400.0,
        dedup_capacity: int = 1_000_000,
        delayed: list[Any] | None = None,
        inflight: dict[str, dict[str, Any]] | None = None,
        seq: list[int] | None = None,
        claims: list[int] | None = None,
        dedup_order: Any = None,
        inflight_timeout: float = 0.0,
    ) -> None:
        super().__init__(
            ready=requests,
            delayed=delayed,
            ledger=seq,
            lock=lock,
            order=order,
            poll_interval=poll_interval,
            route_of=_raw_route,
            priority_of=_raw_priority,
            inflight=inflight,
            inflight_timeout=inflight_timeout,
            dedup=dedup,
            dedup_order=dedup_order,
            dedup_ttl=dedup_ttl,
            dedup_capacity=dedup_capacity,
            label="request",
        )
        self._claims = claims if claims is not None else [0]

    def _note_claim_locked(self) -> None:
        self._claims[0] = int(self._claims[0]) + 1

    async def put(self, request: Request, *, skip_dedup: bool = False) -> bool:
        raw = request.to_dict()
        with self._lock:
            if (
                not skip_dedup
                and not request.dont_filter
                and not self._admit_fingerprint_locked(request_fingerprint(request), time.time())
            ):
                return False
            self._append_locked(raw)
            return True

    async def claim(
        self,
        routes: set[str] | None = None,
        timeout: float = 0.0,
    ) -> Request | None:
        raw = await self._claim_raw(routes, timeout)
        return None if raw is None else Request.from_dict(raw)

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
        "tasks": task_queue._ready_map,
        "delayed": task_queue._delayed_list,
        "seq": task_queue._ledger,
        "lock": task_queue._lock,
        "inflight": task_queue._inflight.records,
        "order": task_queue._order,
        "poll_interval": task_queue._poll_interval,
        "inflight_timeout": task_queue._inflight.inflight_timeout,
        "dedup": task_queue._dedup.membership,
        "dedup_order": task_queue._dedup.order,
        "dedup_ttl": task_queue._dedup_ttl,
        "dedup_capacity": task_queue._dedup_capacity,
    }


def shared_request_queue_config(queue: SharedMemoryRequestQueue) -> dict[str, Any]:
    return {
        "kind": "shared",
        "requests": queue._ready_map,
        "delayed": queue._delayed_list,
        "seq": queue._ledger,
        "lock": queue._lock,
        "dedup": queue._dedup.membership,
        "dedup_order": queue._dedup.order,
        "inflight": queue._inflight.records,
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
            inflight=config.get("inflight"),
            seq=config.get("seq"),
            poll_interval=config.get("poll_interval", 0.05),
            inflight_timeout=config.get("inflight_timeout", 0.0),
            dedup=config.get("dedup"),
            dedup_order=config.get("dedup_order"),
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
            inflight=config.get("inflight"),
            seq=config.get("seq"),
            claims=config.get("claims"),
            dedup_order=config.get("dedup_order"),
            poll_interval=config.get("poll_interval", 0.05),
            inflight_timeout=config.get("inflight_timeout", 0.0),
        )
    raise ConfigError(f"unknown process request queue config: {kind!r}")
