from __future__ import annotations

import logging
import uuid
from typing import Any

from .cookies import CookieJar
from .utils import maybe_await

logger = logging.getLogger("pcrawl.session")


class WorkerSession:
    """Per-session state owned by one worker.

    ``leases`` holds native purser ``Lease`` objects keyed by pool name; the
    spider acquires and stores them itself. ``user`` is free-form spider state
    scoped to the session (browser objects, login results, ...). Call
    ``invalidate`` when the session's resources became unusable; the worker
    then finishes the current task/request and opens a fresh session.
    """

    def __init__(self, *, worker_id: str) -> None:
        self.id = uuid.uuid4().hex
        self.worker_id = worker_id
        self.leases: dict[str, Any] = {}
        self.user: dict[str, Any] = {}
        self.cookies = CookieJar()
        self.outcome: Any = None
        self.invalidated = False

    def invalidate(self, outcome: Any = None) -> None:
        """Recycle the session once the current unit of work finishes."""

        self.outcome = outcome
        self.invalidated = True

    async def release(self, name: str, *, outcome: Any = None) -> bool:
        """Release one stored lease; missing names are a no-op success."""

        lease = self.leases.pop(name, None)
        if lease is None:
            return True
        return bool(
            await maybe_await(
                lease.release(
                    outcome=outcome if outcome is not None else self.outcome,
                )
            )
        )

    async def release_all(self, *, outcome: Any = None) -> None:
        """Release every stored lease; individual failures are logged only."""

        effective = outcome if outcome is not None else self.outcome
        leases, self.leases = self.leases, {}
        for name, lease in leases.items():
            try:
                await maybe_await(lease.release(outcome=effective))
            except Exception:
                logger.exception("failed to release session lease %s", name)
