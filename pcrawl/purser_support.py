"""Lazy purser integration helpers.

pcrawl stays importable without purser installed, so every purser import in
this module happens inside a function.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .exceptions import ConfigError
from .utils import load_object

logger = logging.getLogger("pcrawl.purser")

_EXHAUSTED = ("PoolEmpty", "PoolExhausted", "QuotaExceeded", "NoSuitableResource")
_LEASE_LOST = ("LeaseLost", "LeaseExpired", "LeaseRevoked")
_LIMIT = ("LeaseLimitReached",)


def _purser() -> Any:
    import purser

    return purser


@dataclass(frozen=True)
class PurserHandoff:
    """Parent-side purser data a worker needs to rebuild its own handle."""

    address: str
    pools: dict[str, str]
    resource_types: dict[str, str]
    sync: bool = False

    def typed_resource_types(self) -> dict[str, type]:
        types: dict[str, type] = {}
        for kind, path in self.resource_types.items():
            try:
                types[str(kind)] = load_object(path)
            except Exception:
                logger.warning(
                    "could not restore resource type %r from %r",
                    kind,
                    path,
                    exc_info=True,
                )
        return types

    def to_config(self) -> dict[str, Any]:
        return {
            "address": self.address,
            "pools": dict(self.pools),
            "resource_types": dict(self.resource_types),
            "sync": self.sync,
        }

    @classmethod
    def from_config(cls, data: Mapping[str, Any]) -> PurserHandoff:
        return cls(
            address=str(data["address"]),
            pools={str(k): str(v) for k, v in (data.get("pools") or {}).items()},
            resource_types={
                str(k): str(v) for k, v in (data.get("resource_types") or {}).items()
            },
            sync=bool(data.get("sync")),
        )


def exhausted_errors() -> tuple[type[BaseException], ...]:
    """Exceptions that mean "no resource right now"; wait and retry."""

    module = _purser()
    return tuple(getattr(module, name) for name in _EXHAUSTED)


def lease_lost_errors() -> tuple[type[BaseException], ...]:
    """Exceptions that mean "this resource is gone"; recycle the session."""

    module = _purser()
    return tuple(getattr(module, name) for name in _LEASE_LOST)


def limit_errors() -> tuple[type[BaseException], ...]:
    """Exceptions that mean "this lease hit its use limit"; recycle it."""

    module = _purser()
    return tuple(getattr(module, name) for name in _LIMIT)


def quota_outcome() -> Any:
    """Release outcome used when a session retired a maxed-out resource."""

    return _purser().UsageOutcome.QUOTA_EXHAUSTED


_PURSER_MATRIX: dict[tuple[str, str], tuple[str, ...]] = {
    ("async", "inline"): ("Purser",),
    ("sync", "inline"): ("SyncPurser", "SyncThreadPurser"),
    ("async", "thread"): ("ThreadPurser",),
    ("sync", "thread"): ("SyncThreadPurser",),
    ("async", "process"): ("ProcessPurser",),
    ("sync", "process"): ("SyncProcessPurser",),
}


def _purser_family(purser: Any, module: Any) -> str | None:
    """Classify a purser facade; ``SyncThreadPurser`` must win over its base."""

    checks = (
        ("SyncProcessPurser", getattr(module, "SyncProcessPurser", None)),
        ("ProcessPurser", getattr(module, "ProcessPurser", None)),
        ("SyncThreadPurser", getattr(module, "SyncThreadPurser", None)),
        ("ThreadPurser", getattr(module, "ThreadPurser", None)),
        ("SyncPurser", getattr(module, "SyncPurser", None)),
        ("Purser", getattr(module, "Purser", None)),
    )
    for name, cls in checks:
        if cls is not None and isinstance(purser, cls):
            return name
    return None


def validate_purser(purser: Any, *, mode: str, syntax: str) -> None:
    """Reject a purser facade that does not match the (syntax, mode) cell."""

    module = _purser()
    family = _purser_family(purser, module)
    if family is None:
        raise ConfigError(
            "start_resources must return a purser facade or None; "
            f"got {type(purser).__name__}"
        )
    expected = _PURSER_MATRIX[(syntax, mode)]
    if family not in expected:
        raise ConfigError(
            f"{syntax} syntax in {mode} mode expects "
            f"{' or '.join(expected)}; start_resources returned {family}"
        )


def handoff_from(purser: Any) -> PurserHandoff | None:
    """Serialize what workers need; ``None`` for an in-process purser."""

    address = scheduler_address(purser)
    if address is None:
        return None
    return PurserHandoff(
        address=address,
        pools=pool_kinds(purser),
        resource_types=resource_type_paths(purser),
        sync=isinstance(purser, _purser().SyncProcessPurser),
    )


def pool_kinds(purser: Any) -> dict[str, str]:
    """Pool name -> kind for the pools the parent process registered."""

    kinds: dict[str, str] = {}
    for name, pool in dict(purser.pools).items():
        kind = getattr(pool, "kind", None)
        if kind:
            kinds[str(name)] = str(kind)
    return kinds


def resource_type_paths(purser: Any) -> dict[str, str]:
    """Kind -> ``module:qualname`` map used to restore types in workers."""

    paths: dict[str, str] = {}
    for kind, cls in dict(purser.resource_types).items():
        module = getattr(cls, "__module__", "")
        qualname = getattr(cls, "__qualname__", "")
        if module and qualname and "<locals>" not in qualname:
            paths[str(kind)] = f"{module}:{qualname}"
    return paths


def scheduler_address(purser: Any) -> str | None:
    """Serialize a ProcessPurser scheduler address for worker processes."""

    address = getattr(purser, "address", None)
    if address is None:
        return None
    return str(address.to_env())


async def open_worker_purser(
    address: str,
    resource_types: Mapping[str, type] | None,
    pools: Mapping[str, str] | None,
    sync: bool = False,
) -> Any:
    """Attach this process to the scheduler and track every parent pool."""

    module = _purser()
    if sync:
        handle = module.SyncProcessPurser.worker(
            address=address,
            resource_types=dict(resource_types or {}),
        )
        for name, kind in (pools or {}).items():
            handle.ensure_pool(name, kind)
        return handle
    handle = module.ProcessPurser.worker(
        address=address,
        resource_types=dict(resource_types or {}),
    )
    for name, kind in (pools or {}).items():
        await handle.ensure_pool(name, kind)
    return handle


async def close_worker_purser(*, sync: bool = False) -> None:
    """Drop the worker handles cached by this process."""

    module = _purser()
    if sync:
        module.SyncProcessPurser.close_worker()
    else:
        await module.ProcessPurser.close_worker()
