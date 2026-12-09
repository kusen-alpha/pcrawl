from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import fields, is_dataclass
from typing import Any

from .exceptions import (
    ConfigError,
    ResourceError,
    ResourceInvalid,
    ResourceUnavailable,
)
from .outcomes import ResourceOutcome
from .settings import PurserMode, Settings

logger = logging.getLogger("pcrawl.resources")

# Local sentinel: pcrawl must stay importable without purser installed, so the
# shared ``purser.protocols.MISSING`` cannot be imported at module scope.
_POOL_MISSING = object()


def resource_types_from_adapters(adapters: Any) -> dict[str, type]:
    """Map adapter kind -> resource class for typed IPC deserialization."""

    types: dict[str, type] = {}
    for adapter in adapters or ():
        kind = getattr(adapter, "kind", None)
        cls = getattr(adapter, "resource_class", None)
        if kind and isinstance(cls, type):
            types[str(kind)] = cls
    return types


def resource_type_paths(adapters: Any) -> dict[str, str]:
    """Importable ``module:qualname`` paths for handing types to workers."""

    paths: dict[str, str] = {}
    for kind, cls in resource_types_from_adapters(adapters).items():
        module = getattr(cls, "__module__", "")
        qualname = getattr(cls, "__qualname__", "")
        if module and qualname and "<locals>" not in qualname:
            paths[kind] = f"{module}:{qualname}"
    return paths


def lease_request_payload(value: Any) -> dict[str, Any]:
    """Normalize a purser ``AcquireRequest`` or mapping into a JSON-safe dict."""

    if value is None:
        return {}
    if is_dataclass(value) and not isinstance(value, type):
        data = {item.name: getattr(value, item.name) for item in fields(value)}
    elif isinstance(value, Mapping):
        data = dict(value)
    else:
        raise TypeError(
            "resource lease must be a purser AcquireRequest, mapping or None; "
            f"got {type(value)!r}"
        )
    if isinstance(data.get("tags"), (set, frozenset)):
        data["tags"] = sorted(data["tags"])
    return data


def _record_payload(record: Any) -> Any:
    to_dict = getattr(record, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    if isinstance(record, Mapping):
        return dict(record)
    raise TypeError("records must contain dict or Resource values")


def _coerce_outcome(value: Any) -> ResourceOutcome:
    if isinstance(value, ResourceOutcome):
        return value
    raw = getattr(value, "value", value)
    try:
        return ResourceOutcome(str(raw))
    except ValueError as exc:
        raise ValueError(f"unknown resource outcome: {value!r}") from exc


class PurserRuntime:
    """Purser-shaped facade handed to ``Spider.start_resources``.

    This is pcrawl's backend selector and lifecycle owner, not a type shipped
    by purser: it resolves ``purser_mode`` (``off``/``embedded``/``local``),
    builds ``EmbeddedPurser`` or ``ProcessPurser`` lazily, injects the
    ``lease_ttl`` default and closes the backend. Management methods
    (``register_adapter``, ``create_pool``, ``ensure_pool``, ``pool``, ...)
    match ``Purser``.

    Leases are not acquired here: session leases go through
    ``WorkerSession.acquire`` / ``WorkerSession.lease`` and request leases
    through ``Request.resources``. With no pools declared it resolves to
    ``off`` and never imports purser.
    """

    def __init__(self, settings: Settings, mode: str) -> None:
        self.settings = settings
        self.mode = mode
        self._adapters: list[Any] = []
        self._pools: dict[str, Any] = {}
        self._pool_meta: dict[str, dict[str, Any]] = {}
        self._purser: Any = None
        self._process: Any = None
        self._backend: ResourceBackend | None = None
        self._resolved: PurserMode | None = None
        self._started = False
        self._closed = False

        if settings.purser_mode == "embedded" and mode in ("thread", "process"):
            raise ConfigError(
                "embedded purser cannot be shared across threads/processes; "
                "use purser_mode='local' or leave it on 'auto'"
            )

    def register_adapter(self, adapter: Any) -> None:
        # Forward when a backend already exists so late registration matches
        # native purser; append only after it succeeds so a failed forward
        # leaves the adapter list unchanged.
        if self._purser is not None:
            self._purser.register_adapter(adapter)
        elif self._process is not None:
            self._process.register_adapter(adapter)
        self._adapters.append(adapter)

    def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Mapping[str, Any] | None = None,
        profile: Any = None,
        **overrides: Any,
    ) -> Any:
        name = str(name)
        if name in self._pools:
            from purser.errors import PoolExists

            raise PoolExists(f"pool {name!r} already exists")
        self._ensure_backend(declaring=True)
        options = dict(overrides)
        options.setdefault("lease_ttl", self.settings.lease_ttl)

        profile_label = profile
        if profile_label is None and isinstance(config, Mapping):
            profile_label = config.get("profile")
        if not isinstance(profile_label, str):
            profile_label = None
        config = self._pin_lease_mode(config, profile, options)

        if self._purser is not None:
            pool = self._purser.create_pool(
                name,
                kind,
                config=config,
                profile=profile,
                **options,
            )
        else:
            self._process.create_pool(
                name,
                kind,
                config=config,
                profile=profile,
                **options,
            )
            # pcrawl's RemotePool exposes a wider read/admin surface than
            # purser's; reuse the process client so the scheduler is the only
            # authority either way.
            pool = RemotePool(
                name,
                self._process.client,
                kind=str(kind),
                profile=profile_label,
            )
        self._pools[name] = pool
        self._pool_meta[name] = {
            "kind": str(getattr(pool, "kind", kind)),
            "profile": getattr(pool, "profile", profile_label),
        }
        return pool

    @staticmethod
    def _pin_lease_mode(
        config: Any, profile: Any, overrides: Mapping[str, Any]
    ) -> Any:
        """Default pcrawl pools to tracked leases.

        ``WorkerSession`` heartbeat, ``release_all`` outcomes, ``use_limit``
        accounting and the ``pool.leases()`` view all assume purser tracks
        leases in coordination. purser's library default is stateless
        sampling, so pcrawl opts into ``acquire_mode="lease"`` unless the
        caller picks a mode through ``config``, ``overrides`` or a profile.
        """

        if "acquire_mode" in overrides:
            return config
        if config is None:
            config = {}
        elif not isinstance(config, Mapping):
            return config
        if config.get("acquire_mode") is not None:
            return config
        selected = profile if profile is not None else config.get("profile")
        if isinstance(selected, Mapping):
            if selected.get("acquire_mode") is not None:
                return config
        elif isinstance(selected, str):
            from purser.config import POOL_PROFILES

            if POOL_PROFILES.get(selected, {}).get("acquire_mode") is not None:
                return config
        merged = dict(config)
        merged["acquire_mode"] = "lease"
        return merged

    def ensure_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Mapping[str, Any] | None = None,
        profile: Any = None,
        **overrides: Any,
    ) -> Any:
        """Return pool ``name``, creating it with ``kind`` when absent."""

        existing = self._pools.get(str(name))
        if existing is not None:
            return existing
        return self.create_pool(
            name, kind, config=config, profile=profile, **overrides
        )

    def get_pool(self, name: str, *, default: Any = _POOL_MISSING) -> Any:
        """Return an existing pool, or ``default`` / raise ``PoolNotFound``."""

        existing = self._pools.get(str(name))
        if existing is not None:
            return existing
        if default is _POOL_MISSING:
            from purser.errors import PoolNotFound

            raise PoolNotFound(f"pool {name!r} does not exist")
        return default

    @property
    def pools(self) -> Mapping[str, Any]:
        """Snapshot of locally registered pools; later changes are not reflected."""

        return dict(self._pools)

    def get_pool_names(self) -> list[str]:
        return list(self._pools)

    async def start(self) -> None:
        if self._resolved is None:
            self._resolved = self._resolve_mode()
        if self._purser is not None and not self._started:
            await self._purser.start()
        if self._process is not None and not self._started:
            await self._process.start()
        self.settings.purser_mode = self._resolved
        self._started = True

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._purser is not None:
            await self._purser.close()
        if self._process is not None:
            await self._process.close()
        self._purser = None
        self._process = None

    @property
    def resolved_mode(self) -> PurserMode:
        return self._resolved or self._resolve_mode()

    @property
    def adapters(self) -> tuple[Any, ...]:
        return tuple(self._adapters)

    @property
    def pool_meta(self) -> dict[str, dict[str, Any]]:
        """Creation-time ``kind``/``profile`` for worker-side pool views."""

        return {name: dict(meta) for name, meta in self._pool_meta.items()}

    @property
    def scheduler_address(self) -> str | None:
        if self._process is None:
            return None
        return self._process.address.to_env()

    @property
    def backend(self) -> ResourceBackend:
        if self._backend is None:
            self._backend = self._make_backend()
        return self._backend

    def _resolve_mode(self, *, declaring: bool = False) -> PurserMode:
        if not self._pools and not declaring:
            return "off"
        configured = self.settings.purser_mode
        if configured != "auto":
            return configured
        return "embedded" if self.mode in ("inline", "async") else "local"

    def _ensure_backend(self, *, declaring: bool = False) -> None:
        if self._resolved is not None:
            if declaring and self._resolved == "off":
                raise ConfigError(
                    "resource pools were declared but purser_mode is 'off'"
                )
            return
        mode = self._resolve_mode(declaring=declaring)
        if mode == "off":
            raise ConfigError(
                "resource pools were declared but purser_mode is 'off'"
            )
        if mode == "embedded":
            from purser import EmbeddedPurser

            self._purser = EmbeddedPurser(
                storage=self.settings.purser_storage,
                coordination=self.settings.purser_coordination,
                sqlite_path=self.settings.purser_sqlite_path,
                redis_url=self.settings.purser_redis_url,
            )
            for adapter in self._adapters:
                self._purser.register_adapter(adapter)
        elif mode == "local":
            from purser import ProcessPurser

            self._process = ProcessPurser(
                storage=self.settings.purser_storage,
                coordination=self.settings.purser_coordination,
                sqlite_path=self.settings.purser_sqlite_path,
                redis_url=self.settings.purser_redis_url,
                start_method=self.settings.purser_start_method,
                adapters=tuple(self._adapters),
                resource_types=resource_types_from_adapters(self._adapters),
            )
        self._resolved = mode

    def _make_backend(self) -> ResourceBackend:
        if self._purser is not None:
            return _EmbeddedBackend(
                self.settings,
                purser=self._purser,
                pools=self._pools,
            )
        if self._process is not None:
            return _LocalBackend(
                self._process.address,
                self.settings,
                resource_types=resource_types_from_adapters(self._adapters),
                pools=self._pool_meta,
            )
        return _NoopBackend()


class LeaseHandle:
    """A thin, backend-neutral view of one purser lease."""

    def __init__(
        self,
        *,
        name: str,
        pool: str,
        raw: Any,
        backend: "ResourceBackend",
        use_limit: int | None = None,
    ) -> None:
        self.name = name
        self.pool = pool
        self.raw = raw
        self._backend = backend
        self.use_limit = use_limit
        self._used = 0
        self.outcome = ResourceOutcome.OK
        self._outcome_explicit = False
        self.released = False

    @property
    def token(self) -> str:
        return str(getattr(self.raw, "token", ""))

    @property
    def resource_id(self) -> str:
        return str(getattr(self.raw, "resource_id", ""))

    @property
    def payload(self) -> dict[str, Any]:
        value = getattr(self.raw, "payload", None)
        return dict(value) if isinstance(value, Mapping) else {}

    @property
    def resource(self) -> Any:
        return getattr(self.raw, "resource", None)

    @property
    def tags(self) -> frozenset[str]:
        resource = self.resource
        tags = getattr(resource, "tags", None) if resource is not None else None
        if tags:
            return frozenset(tags)
        return frozenset()

    @property
    def used(self) -> int:
        return self._used

    @property
    def consumer(self) -> str | None:
        return getattr(self.raw, "consumer", None)

    @property
    def slots(self) -> int:
        return int(getattr(self.raw, "slots", 1))

    @property
    def started_at(self) -> float:
        return float(getattr(self.raw, "started_at", 0.0))

    @property
    def expires_at(self) -> float:
        return float(getattr(self.raw, "expires_at", 0.0))

    @property
    def heartbeat_at(self) -> float:
        return float(getattr(self.raw, "heartbeat_at", 0.0))

    @property
    def priority(self) -> int:
        return int(getattr(self.raw, "priority", 0))

    @property
    def trace_id(self) -> str | None:
        return getattr(self.raw, "trace_id", None)

    @property
    def target(self) -> str | None:
        return getattr(self.raw, "target", None)

    def expired(self, now: float | None = None) -> bool:
        check = getattr(self.raw, "expired", None)
        if callable(check):
            return bool(check(now))
        expires_at = self.expires_at
        return expires_at > 0 and (time.time() if now is None else now) >= expires_at

    def mark_used(self, count: int = 1) -> None:
        if self.released:
            raise RuntimeError("lease has already been released")
        if count < 0:
            raise ValueError("count must be >= 0")
        self._used += count
        raw_used = getattr(self.raw, "used", None)
        if raw_used is not None:
            try:
                self.raw.used = self._used
            except Exception:
                logger.debug("could not update raw lease used counter", exc_info=True)
        if self.use_limit is not None and self._used > self.use_limit:
            raise ResourceInvalid(ResourceOutcome.QUOTA_EXHAUSTED)

    def set_outcome(self, outcome: Any) -> None:
        self.outcome = _coerce_outcome(outcome)
        self._outcome_explicit = True

    async def renew(self) -> bool:
        if self.released:
            return False
        return await self._backend.renew(self)

    async def release(
        self,
        outcome: Any = None,
        used: int | None = None,
    ) -> bool:
        if self.released:
            return True
        if outcome is not None and not self._outcome_explicit:
            self.outcome = _coerce_outcome(outcome)
        self.released = True
        return await self._backend.release(
            self,
            outcome=self.outcome,
            used=self._used if used is None else used,
        )


class WorkerSession:
    """One worker-session epoch: leases plus user-owned state.

    A session owns its session-scoped leases, renews them while the worker is
    active, and releases them together when the worker session ends.
    """

    def __init__(
        self,
        *,
        manager: "ResourceManager",
        worker_id: str,
        heartbeat_interval: float | None = None,
    ) -> None:
        self.id = uuid.uuid4().hex
        self.manager = manager
        self.worker_id = worker_id
        self.leases: dict[str, LeaseHandle] = {}
        self.user: dict[str, Any] = {}
        self.outcome = ResourceOutcome.OK
        self.heartbeat_error: BaseException | None = None
        # The backend stopped accepting renewals (lease revoked or expired);
        # the worker must stop using this session.
        self.lease_lost = False
        # ``invalidate`` was called; the worker closes the session at the next
        # safe point even when the caller did not raise ``ResourceInvalid``.
        self.invalidated = False
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_task: asyncio.Task[None] | None = None

    def get(self, name: str) -> LeaseHandle:
        try:
            return self.leases[name]
        except KeyError as exc:
            available = ", ".join(self.leases) or "<none>"
            raise KeyError(f"resource {name!r} is not leased; available: {available}") from exc

    def __getitem__(self, name: str) -> LeaseHandle:
        return self.get(name)

    def __contains__(self, name: str) -> bool:
        return name in self.leases

    async def acquire(
        self,
        pool: str,
        req: Any = None,
        **overrides: Any,
    ) -> LeaseHandle:
        held = self.leases.get(pool)
        if held is not None and not held.released:
            return held
        if held is not None:
            self.leases.pop(pool, None)
        handle = await self.manager.acquire(
            pool,
            req,
            consumer=f"{self.worker_id}:{self.id}",
            **overrides,
        )
        self.leases[pool] = handle
        if self._heartbeat_interval is not None:
            self.start_heartbeat(self._heartbeat_interval)
        return handle

    @asynccontextmanager
    async def lease(
        self,
        pool: str,
        req: Any = None,
        **overrides: Any,
    ) -> AsyncIterator[LeaseHandle]:
        """Acquire for a block, then release before the session ends.

        Mirrors ``pool.lease(...)`` in purser. An already-held session lease
        is yielded as-is and left held, so nesting cannot drop it early.
        """

        held = self.leases.get(pool)
        already_held = held is not None and not held.released
        handle = await self.acquire(pool, req, **overrides)
        try:
            yield handle
        finally:
            if not already_held:
                await self.release(pool)

    async def release(
        self,
        name: str,
        outcome: Any = None,
        used: int | None = None,
    ) -> bool:
        handle = self.leases.pop(name, None)
        if handle is None:
            return True
        return await handle.release(outcome=outcome, used=used)

    def invalidate(self, outcome: Any) -> None:
        final = _coerce_outcome(outcome)
        self.outcome = final
        self.invalidated = True
        for handle in self.leases.values():
            handle.set_outcome(final)

    def start_heartbeat(self, interval: float) -> None:
        if self._heartbeat_task is not None or not self.leases:
            return
        self._heartbeat_task = asyncio.create_task(self._heartbeat(max(0.01, interval)))

    async def stop_heartbeat(self) -> None:
        task, self._heartbeat_task = self._heartbeat_task, None
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            return

    async def _heartbeat(self, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            for handle in list(self.leases.values()):
                if handle.released:
                    continue
                try:
                    renewed = await handle.renew()
                except Exception as exc:
                    self.heartbeat_error = exc
                    logger.warning(
                        "lease heartbeat failed for %s/%s: %s",
                        self.worker_id,
                        handle.name,
                        exc,
                    )
                    continue
                if renewed is False:
                    self.lease_lost = True
                    self.heartbeat_error = ResourceError(
                        f"lease {self.worker_id}/{handle.name} is no longer valid"
                    )
                    logger.warning(
                        "lease lost for %s/%s; recycling the session",
                        self.worker_id,
                        handle.name,
                    )
                    return

    async def release_all(self, outcome: Any = None) -> None:
        await self.stop_heartbeat()
        final_outcome = self.outcome if outcome is None else _coerce_outcome(outcome)
        for name in reversed(list(self.leases)):
            try:
                await self.release(name, outcome=final_outcome)
            except Exception:
                logger.exception("failed to release resource %s", name)
        self.leases.clear()


class RemotePool:
    """Worker-side view of a pool owned by the local scheduler process.

    Exposes the portable subset of ``purser.ResourcePool`` — reads, admin
    calls, ``upsert`` and ``generate`` — over IPC. Every method is a
    coroutine so worker-side code matches the embedded backend.

    Lease lifecycle methods are intentionally rejected here: pcrawl owns
    leases through :meth:`WorkerSession.acquire` and ``Request.resources``.
    ``upsert``/``generate`` return ``ImportReport``, ``leases()``
    returns lease-shaped objects and resource reads return ``Resource``
    objects, matching embedded purser.
    """

    def __init__(
        self,
        name: str,
        client: Any,
        *,
        kind: str | None = None,
        profile: str | None = None,
    ) -> None:
        self.name = name
        self.kind = kind
        self.profile = profile
        self._client = client

    def __repr__(self) -> str:
        return f"RemotePool(name={self.name!r}, kind={self.kind!r})"

    async def _call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.to_thread(
            self._client.pool_call,
            self.name,
            method,
            *args,
            **kwargs,
        )

    def _resource_cls(self, kind: str) -> type | None:
        return self._client.resource_class(kind)

    def _resource_view(self, data: Any) -> Any:
        if not isinstance(data, Mapping):
            return data
        from purser.local.client import resource_from_dict

        kind = str(data.get("kind", ""))
        return resource_from_dict(dict(data), self._resource_cls(kind))

    def _lease_view(self, data: Any) -> Any:
        if not isinstance(data, Mapping):
            return data
        from purser.local.client import RemoteLease

        resource = data.get("resource")
        kind = str(resource.get("kind", "")) if isinstance(resource, Mapping) else ""
        return RemoteLease(
            self._client,
            dict(data),
            resource_cls=self._resource_cls(kind),
        )

    @staticmethod
    def _import_report(data: Any) -> Any:
        if not isinstance(data, Mapping):
            return data
        from purser.facade import ImportReport

        return ImportReport(
            imported=int(data.get("imported", 0)),
            updated=int(data.get("updated", 0)),
            skipped=int(data.get("skipped", 0)),
            errors=list(data.get("errors") or []),
            batch_id=data.get("batch_id"),
            validation=list(data.get("validation") or []),
        )

    def _lease_scope_error(self, method: str) -> ConfigError:
        return ConfigError(
            f"RemotePool.{method} is not available: pcrawl owns lease "
            "lifecycles; use ctx.get_pool(name).acquire(...), "
            "session.acquire(...) or Request.resources={...}"
        )

    async def acquire(self, *args: Any, **kwargs: Any) -> Any:
        raise self._lease_scope_error("acquire()")

    async def release(self, *args: Any, **kwargs: Any) -> Any:
        raise self._lease_scope_error("release()")

    async def renew(self, *args: Any, **kwargs: Any) -> Any:
        raise self._lease_scope_error("renew()")

    @asynccontextmanager
    async def lease(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        raise self._lease_scope_error("lease()")
        yield None

    async def stats(self) -> Any:
        return await self._call("stats")

    async def counts(self, **kwargs: Any) -> Any:
        return await self._call("counts", **kwargs)

    async def leases(self, resource_id: str | None = None) -> Any:
        value = await self._call("leases", resource_id)
        if isinstance(value, list):
            return [self._lease_view(item) for item in value]
        return value

    async def describe(self, resource: Any, *, secret: bool = False) -> Any:
        snapshot = resource.to_dict() if hasattr(resource, "to_dict") else resource
        return await self._call("describe", snapshot, secret=secret)

    async def query(self, **kwargs: Any) -> Any:
        value = await self._call("query", **kwargs)
        if isinstance(value, list):
            return [self._resource_view(item) for item in value]
        return value

    async def get(self, resource_id: str) -> Any:
        return self._resource_view(await self._call("get", resource_id))

    async def require(self, resource_id: str) -> Any:
        return self._resource_view(await self._call("require", resource_id))

    async def count_matching(self, **kwargs: Any) -> Any:
        return await self._call("count_matching", **kwargs)

    async def batches(self) -> Any:
        return await self._call("batches")

    async def validate_jobs(self) -> Any:
        return await self._call("validate_jobs")

    async def validate_job(self, job_id: str) -> Any:
        return await self._call("validate_job", job_id)

    async def cancel_validate_job(self, job_id: str) -> Any:
        return await self._call("cancel_validate_job", job_id)

    async def validate(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("validate", resource_id, **kwargs)

    async def upsert(self, records: Any, **kwargs: Any) -> Any:
        payload = [_record_payload(record) for record in records]
        value = await self._call("upsert", payload, **kwargs)
        return self._import_report(value)

    async def generate(self, specs: Any, **kwargs: Any) -> Any:
        payload = [_record_payload(spec) for spec in specs]
        value = await self._call("generate", payload, **kwargs)
        return self._import_report(value)

    async def reconfigure(self, **updates: Any) -> Any:
        return await self._call("reconfigure", **updates)

    async def ban(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("ban", resource_id, **kwargs)

    async def unban(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("unban", resource_id, **kwargs)

    async def suspend(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("suspend", resource_id, **kwargs)

    async def resume(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("resume", resource_id, **kwargs)

    async def top_up(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("top_up", resource_id, **kwargs)

    async def drain(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("drain", resource_id, **kwargs)

    async def cancel_drain(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("cancel_drain", resource_id, **kwargs)

    async def restore(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("restore", resource_id, **kwargs)

    async def set_state(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("set_state", resource_id, **kwargs)

    async def force_revoke(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("force_revoke", resource_id, **kwargs)

    async def update(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("update", resource_id, **kwargs)

    async def switch(self, resource_id: str, **kwargs: Any) -> Any:
        return await self._call("switch", resource_id, **kwargs)

    async def move(
        self, resource_id: str, target_pool: Any, **kwargs: Any
    ) -> Any:
        return await self._call(
            "move", resource_id, target_pool, **kwargs
        )

    async def recall(self, batch_id: str, **kwargs: Any) -> Any:
        return await self._call("recall", batch_id, **kwargs)

    async def release_consumer(self, consumer: str, **kwargs: Any) -> Any:
        return await self._call("release_consumer", consumer, **kwargs)

    async def maintain(self, name: str) -> Any:
        return await self._call("maintain", name)


class ManagedPool:
    """Session-aware pool facade returned by ``SpiderContext.get_pool``.

    Management calls are forwarded to the underlying pool (native
    ``purser.ResourcePool`` or :class:`RemotePool`); lease calls are routed
    through :class:`WorkerSession` and the current request lease map so
    pcrawl keeps ownership, heartbeat and outcome accounting.
    """

    def __init__(
        self,
        raw: Any,
        *,
        session: WorkerSession,
        name: str | None = None,
        request_leases: dict[str, LeaseHandle] | None = None,
    ) -> None:
        self.raw = raw
        self.name = str(name or getattr(raw, "name", ""))
        if not self.name:
            raise ConfigError("ManagedPool requires a non-empty pool name")
        self._session = session
        self._request_leases = request_leases

    def __repr__(self) -> str:
        return f"ManagedPool(name={self.name!r}, kind={self.kind!r})"

    @property
    def kind(self) -> str | None:
        kind = getattr(self.raw, "kind", None)
        if kind is None:
            kind = getattr(getattr(self.raw, "cfg", None), "kind", None)
        return str(kind) if kind is not None else None

    @property
    def profile(self) -> str | None:
        profile = getattr(self.raw, "profile", None)
        return str(profile) if profile is not None else None

    def _live_request_lease(self) -> LeaseHandle | None:
        if self._request_leases is None:
            return None
        handle = self._request_leases.get(self.name)
        if handle is not None and not handle.released:
            return handle
        return None

    def _live_session_lease(self) -> LeaseHandle | None:
        handle = self._session.leases.get(self.name)
        if handle is not None and not handle.released:
            return handle
        return None

    def _select(self, lease: LeaseHandle | None) -> tuple[LeaseHandle | None, bool]:
        request_handle = self._live_request_lease()
        if lease is None:
            if request_handle is not None:
                return request_handle, True
            return self._live_session_lease(), False
        if not isinstance(lease, LeaseHandle):
            raise ConfigError(
                "ManagedPool.release()/renew() expects the LeaseHandle returned "
                f"by acquire(); got {type(lease).__name__}"
            )
        if lease.released:
            return None, False
        if lease.pool != self.name:
            raise ConfigError(
                f"lease belongs to pool {lease.pool!r}, not {self.name!r}"
            )
        session_handle = self._live_session_lease()
        for handle, request_scoped in (
            (request_handle, True),
            (session_handle, False),
        ):
            if handle is None:
                continue
            if lease is handle or (
                lease.token and handle.token and lease.token == handle.token
            ):
                return handle, request_scoped
        raise ConfigError(
            f"lease {lease.token!r} is not held by pcrawl for pool {self.name!r}; "
            f"use ctx.get_pool({self.name!r}).acquire() or ctx.get_lease(...)"
        )

    async def acquire(self, req: Any = None, **overrides: Any) -> LeaseHandle:
        request_handle = self._live_request_lease()
        if request_handle is not None:
            if req is not None or overrides:
                logger.debug(
                    "ManagedPool.acquire(%s) reuses the live request lease; "
                    "request options were ignored",
                    self.name,
                )
            return request_handle
        return await self._session.acquire(self.name, req, **overrides)

    async def release(
        self,
        lease: LeaseHandle | None = None,
        *,
        outcome: Any = None,
        used: int | None = None,
    ) -> bool:
        if used is not None and used < 0:
            raise ConfigError("used must be >= 0")
        handle, request_scoped = self._select(lease)
        if handle is None:
            return True
        if request_scoped:
            try:
                return await handle.release(outcome=outcome, used=used)
            finally:
                if self._request_leases is not None:
                    self._request_leases.pop(self.name, None)
        return await self._session.release(self.name, outcome=outcome, used=used)

    async def renew(self, lease: LeaseHandle | None = None) -> bool:
        handle, _ = self._select(lease)
        if handle is None:
            return False
        return await handle.renew()

    @asynccontextmanager
    async def lease(
        self, req: Any = None, **overrides: Any
    ) -> AsyncIterator[LeaseHandle]:
        request_handle = self._live_request_lease()
        if request_handle is not None:
            yield request_handle
            return
        async with self._session.lease(self.name, req, **overrides) as handle:
            yield handle

    async def release_consumer(self, consumer: str, **kwargs: Any) -> Any:
        own = {
            f"{self._session.worker_id}:{self._session.id}",
            f"{self._session.worker_id}:{self._session.id}:request",
        }
        if consumer in own:
            raise ConfigError(
                f"release_consumer({consumer!r}) targets a pcrawl-owned consumer; "
                "use ctx.get_pool(...).release() or session.release_all()"
            )
        method = getattr(self.raw, "release_consumer", None)
        if method is None:
            raise AttributeError(
                f"{type(self.raw).__name__} has no release_consumer()"
            )
        return await method(consumer, **kwargs)

    def _unsupported(self, method: str) -> ConfigError:
        return ConfigError(
            f"ManagedPool.{method}() is not supported: pcrawl tracks one lease "
            "per pool per scope; call acquire() or declare Request.resources"
        )

    async def acquire_many(self, *args: Any, **kwargs: Any) -> Any:
        raise self._unsupported("acquire_many()")

    async def acquire_bundle(self, *args: Any, **kwargs: Any) -> Any:
        raise self._unsupported("acquire_bundle()")

    async def release_bundle(self, *args: Any, **kwargs: Any) -> Any:
        raise self._unsupported("release_bundle()")

    _FORWARDED = frozenset(
        {
            "stats",
            "counts",
            "leases",
            "describe",
            "query",
            "get",
            "require",
            "count_matching",
            "batches",
            "validate_jobs",
            "validate_job",
            "cancel_validate_job",
            "validate",
            "upsert",
            "generate",
            "reconfigure",
            "ban",
            "unban",
            "suspend",
            "resume",
            "top_up",
            "drain",
            "cancel_drain",
            "restore",
            "set_state",
            "force_revoke",
            "update",
            "switch",
            "move",
            "recall",
            "maintain",
            "release_consumer",
        }
    )
    _ADMIN = frozenset(
        {
            "validate",
            "ban",
            "unban",
            "suspend",
            "resume",
            "top_up",
            "drain",
            "cancel_drain",
            "restore",
            "set_state",
            "force_revoke",
            "update",
            "switch",
            "move",
            "recall",
            "maintain",
        }
    )

    def __getattr__(self, item: str) -> Any:
        if item.startswith("_") or item not in self._FORWARDED:
            raise AttributeError(
                f"ManagedPool({self.name!r}) does not expose {item!r}; "
                "lease calls go through acquire()/release()/renew()/lease(), "
                "and pool lifecycle stays owned by pcrawl"
            )
        target = self.raw
        if item in self._ADMIN:
            admin = getattr(self.raw, "admin", None)
            if admin is not None and hasattr(admin, item):
                target = admin
        if not hasattr(target, item):
            raise AttributeError(
                f"{type(target).__name__} has no {item}()"
            )
        return getattr(target, item)

    def __getstate__(self) -> Any:
        raise ConfigError(
            f"ManagedPool({self.name!r}) is worker-local and cannot be pickled; "
            "call ctx.get_pool() inside the worker"
        )


class ResourceBackend:
    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def acquire(
        self,
        pool: str,
        *,
        request: Mapping[str, Any],
    ) -> LeaseHandle:
        raise NotImplementedError

    async def release(
        self,
        handle: LeaseHandle,
        *,
        outcome: ResourceOutcome,
        used: int,
    ) -> bool:
        raise NotImplementedError

    async def renew(self, handle: LeaseHandle) -> bool:
        return True

    def pool(self, name: str) -> Any:
        raise NotImplementedError


class _NoopBackend(ResourceBackend):
    async def acquire(
        self,
        pool: str,
        *,
        request: Mapping[str, Any],
    ) -> LeaseHandle:
        raise ResourceUnavailable(
            "resource backend is off; call purser_runtime.create_pool(...) in "
            "start_resources or set purser_mode='embedded'/'local'"
        )

    async def release(self, handle: LeaseHandle, *, outcome: ResourceOutcome, used: int) -> bool:
        return True

    def pool(self, name: str) -> Any:
        raise ResourceUnavailable("resource backend is disabled")


class _EmbeddedBackend(ResourceBackend):
    """Backend view over a Purser owned by ``PurserRuntime``."""

    def __init__(
        self,
        settings: Settings,
        *,
        purser: Any,
        pools: Mapping[str, Any],
    ) -> None:
        self.settings = settings
        self._purser = purser
        self._pools = dict(pools)

    async def close(self) -> None:
        # PurserRuntime owns the Purser lifecycle.
        return None

    async def acquire(
        self,
        pool: str,
        *,
        request: Mapping[str, Any],
    ) -> LeaseHandle:
        from purser import AcquireRequest

        pool_obj = self._pools.get(pool)
        if pool_obj is None:
            raise ResourceUnavailable(f"unknown purser pool {pool!r}")
        raw = await pool_obj.acquire(AcquireRequest(**dict(request)))
        return LeaseHandle(
            name=pool,
            pool=pool,
            raw=raw,
            backend=self,
            use_limit=request.get("use_limit"),
        )

    async def release(
        self,
        handle: LeaseHandle,
        *,
        outcome: ResourceOutcome,
        used: int,
    ) -> bool:
        pool_obj = self._pools.get(handle.pool)
        if pool_obj is None:
            return False
        return await pool_obj.release(
            handle.raw,
            outcome=outcome.value,
            used=used,
        )

    async def renew(self, handle: LeaseHandle) -> bool:
        from purser.errors import (
            LeaseExpired,
            LeaseLimitReached,
            LeaseLost,
            LeaseRevoked,
        )

        pool_obj = self._pools.get(handle.pool)
        if pool_obj is None:
            return False
        try:
            await pool_obj.renew(handle.raw)
        except (LeaseExpired, LeaseLimitReached, LeaseLost, LeaseRevoked):
            return False
        return True

    def pool(self, name: str) -> Any:
        pool_obj = self._pools.get(name)
        if pool_obj is None:
            raise ResourceUnavailable(f"unknown purser pool {name!r}")
        return pool_obj


class _LocalBackend(ResourceBackend):
    def __init__(
        self,
        address: Any,
        settings: Settings,
        resource_types: dict[str, type] | None = None,
        pools: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self.address = address
        self.settings = settings
        self._pools = {name: dict(meta) for name, meta in (pools or {}).items()}
        from purser.local.client import LocalSchedulerClient

        self._client = LocalSchedulerClient(address, resource_types=resource_types)

    async def close(self) -> None:
        self._client.close()

    async def acquire(
        self,
        pool: str,
        *,
        request: Mapping[str, Any],
    ) -> LeaseHandle:
        payload = dict(request)
        payload = {key: value for key, value in payload.items() if value is not None}
        raw = await asyncio.to_thread(
            self._client.acquire,
            pool,
            payload,
            timeout=payload.get("timeout"),
        )
        return LeaseHandle(
            name=pool,
            pool=pool,
            raw=raw,
            backend=self,
            use_limit=request.get("use_limit"),
        )

    async def release(
        self,
        handle: LeaseHandle,
        *,
        outcome: ResourceOutcome,
        used: int,
    ) -> bool:
        return await asyncio.to_thread(
            self._client.release,
            handle.pool,
            handle.token,
            outcome=outcome.value,
            used=used,
        )

    async def renew(self, handle: LeaseHandle) -> bool:
        from purser.errors import (
            LeaseExpired,
            LeaseLimitReached,
            LeaseLost,
            LeaseRevoked,
        )

        try:
            await asyncio.to_thread(
                self._client.renew,
                handle.pool,
                handle.token,
                used=handle.used,
            )
        except (LeaseExpired, LeaseLimitReached, LeaseLost, LeaseRevoked):
            return False
        return True

    def pool(self, name: str) -> Any:
        if self._pools and name not in self._pools:
            raise ResourceUnavailable(f"unknown purser pool {name!r}")
        meta = self._pools.get(name, {})
        return RemotePool(
            name,
            self._client,
            kind=meta.get("kind"),
            profile=meta.get("profile"),
        )


class ResourceManager:
    """Owns the resource backend and exposes the leases used by sessions."""

    def __init__(self, backend: ResourceBackend, settings: Settings) -> None:
        self.backend = backend
        self.settings = settings

    async def start(self) -> None:
        await self.backend.start()

    async def close(self) -> None:
        await self.backend.close()

    async def acquire(
        self,
        pool: str,
        req: Any = None,
        *,
        consumer: str,
        **overrides: Any,
    ) -> LeaseHandle:
        payload = lease_request_payload(req)
        payload.update(overrides)
        payload["consumer"] = consumer
        try:
            return await self.backend.acquire(pool, request=payload)
        except (ResourceInvalid, ResourceUnavailable):
            raise
        except Exception as exc:
            raise ResourceUnavailable(
                f"could not acquire resource {pool!r}: {exc}"
            ) from exc

    def pool(self, name: str) -> Any:
        return self.backend.pool(name)


def make_backend(
    settings: Settings,
    scheduler: Any = None,
    resource_types: dict[str, type] | None = None,
    pools: Mapping[str, Mapping[str, Any]] | None = None,
) -> ResourceBackend:
    if settings.purser_mode == "off":
        return _NoopBackend()
    if settings.purser_mode == "local":
        if scheduler is None:
            raise ConfigError(
                "purser_mode='local' requires a scheduler address"
            )
        return _LocalBackend(
            scheduler.address,
            settings,
            resource_types,
            pools,
        )
    if settings.purser_mode == "embedded":
        raise ConfigError(
            "embedded purser is owned by PurserRuntime; workers must use "
            "purser_mode='local' or 'off'"
        )
    if settings.purser_mode == "auto":
        raise ConfigError("purser_mode='auto' must be resolved before creating a backend")
    raise ConfigError(f"unknown purser_mode: {settings.purser_mode!r}")
