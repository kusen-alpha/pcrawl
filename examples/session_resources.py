from __future__ import annotations

from purser import AcquireRequest, EmbeddedPurser, ProcessPurser

from pcrawl import AsyncSpider, Item, Settings, Task


class AccountSessionSpider(AsyncSpider):
    """Native purser session-resource example.

    ``start_resources`` gets the execution mode and returns the purser facade
    the engine should own: ``EmbeddedPurser`` for inline/async runs and a local
    ``ProcessPurser`` when workers live in other threads or processes. Inside a
    session the spider talks to the pool exactly like standalone purser:
    ``ctx.purser.pool(name).acquire(...)`` and ``lease.release(...)``.
    """

    name = "account-session"
    custom_settings = Settings(workers=2, resource_retries=5)

    async def start_resources(self, *, mode):
        ps = EmbeddedPurser() if mode in ("inline", "async") else ProcessPurser()
        ps.create_pool(
            "account",
            "account",
            acquire_mode="lease",
            max_slots=1,
            wait_timeout=30,
        )
        await ps.pool("account").upsert(
            [
                {"id": "acct-1", "username": "user-1", "password": "secret-1"},
                {"id": "acct-2", "username": "user-2", "password": "secret-2"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        for index in range(6):
            yield Task(payload={"query": f"item-{index}"})

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("account").acquire(
            AcquireRequest(use_limit=10, timeout=30)
        )
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def start_requests(self, task, ctx):
        account = ctx.user["account"]
        yield Item(
            query=task.payload["query"],
            account=account.get("username") or account.get("id"),
            session_id=ctx.session.id,
        )

    def close_session(self, ctx, reason):
        ctx.session.user.clear()
