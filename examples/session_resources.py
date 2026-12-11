from __future__ import annotations

from purser import AcquireRequest, ProcessPurser, Purser, ThreadPurser

from pcrawl import Item, Settings, Spider, Task


class AccountSessionSpider(Spider):
    """Native purser session-resource example.

    ``start_resources`` gets the execution mode and returns the facade the
    engine should own: ``Purser`` for inline runs, ``ThreadPurser`` for thread
    runs and a local ``ProcessPurser`` for process runs. Inside a session the
    spider talks to the pool exactly like standalone purser:
    ``await ctx.purser.get_pool(name)`` then ``pool.acquire(...)``.
    """

    name = "account-session"
    custom_settings = Settings(workers=2, resource_retries=5)

    async def start_resources(self, *, mode):
        if mode == "inline":
            ps = Purser()
        elif mode == "thread":
            ps = ThreadPurser()
        else:
            ps = ProcessPurser()
        pool = await ps.create_pool(
            "account",
            "account",
            acquire_mode="lease",
            max_slots=1,
            wait_timeout=30,
        )
        await pool.upsert(
            [
                {"id": "acct-1", "username": "user-1", "password": "secret-1"},
                {"id": "acct-2", "username": "user-2", "password": "secret-2"},
            ],
            import_validate="on_import",
        )
        return ps

    async def start_tasks(self, ctx=None):
        for index in range(6):
            yield Task(payload={"query": f"item-{index}"})

    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("account")
        lease = await pool.acquire(AcquireRequest(use_limit=10, timeout=30))
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def start_requests(self, task, ctx):
        account = ctx.user["account"]
        yield Item(
            query=task.payload["query"],
            account=account.get("username") or account.get("id"),
            session_id=ctx.session.id,
        )

    async def close_session(self, ctx, reason):
        ctx.session.user.clear()
