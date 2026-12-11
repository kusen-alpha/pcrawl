# 资源会话

pcrawl 只托管 purser 实例，不内置任何资源类型。账号、代理、浏览器、设备都由你的 `Spider` 子类通过 purser 原生 API 声明和使用；池的创建、租约、异常全部是 purser 自己的形状，pcrawl 不加包装。

pcrawl 只做三件事：

1. 把执行模式告诉 `start_resources`，由你构造与 (语法, 模式) 对应的 purser 门面；
2. 在 worker 会话建立与结束时调用 `open_session` / `close_session`，并保证会话结束时归还 `ctx.session.leases` 中登记的全部租约；
3. 识别 purser 的“无资源”“租约丢失”“用量到顶”三类异常，驱动会话重试与重建。

## 不需要资源时

不实现 `start_resources`、或让它返回 `None` 时：

- 不启动任何 purser 门面；
- 不导入 purser；
- 三种执行模式都按普通 HTTP 采集运行。

不要在 Spider 上再写 `resources = {...}`：该写法已删除，引擎会直接报 `ConfigError`。

## 声明资源

```python
from purser import AcquireRequest, ProcessPurser, Purser, ThreadPurser

from pcrawl import Item, Spider, Settings, Task


class AccountSpider(Spider):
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
                {"id": "a1", "username": "u1"},
                {"id": "a2", "username": "u2"},
            ],
            import_validate="on_import",
        )
        return ps

    async def start_tasks(self, ctx=None):
        for index in range(10):
            yield Task(payload={"query": f"item-{index}"})

    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("account")
        lease = await pool.acquire(AcquireRequest(use_limit=10, timeout=30))
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def start_requests(self, task, ctx):
        yield Item(
            query=task.payload["query"],
            account=ctx.user["account"]["username"],
        )
```

规则只有三条：

- `start_resources(self, *, mode)` 必须返回与当前 (语法, 模式) 对应的门面，或 `None`；
- `mode` 是 `inline` / `thread` / `process`；
- `create_pool()`、`get_pool()`、`acquire()`、`release()`、`upsert()` 全部直接调用 purser，pcrawl 不提供同名的转发方法。

`create_pool()` 的参数就是门面自己的 `create_pool()` 参数：`name`、`kind` 以及任意池配置覆盖项（`config=`、`profile=`、`acquire_mode=`、`max_slots=` 等）。返回值就是原始池对象：

```python
proxy = await ps.create_pool(
    "proxy",
    "proxy",
    acquire_mode="stateless",
    max_slots=20,
    profile="validated",
    lease_ttl=120,
)
await proxy.upsert(records, import_validate="on_import")
```

`acquire_mode` 与单独使用 purser 时含义相同。需要独占的会话资源（账号、设备、浏览器）通常用 `"lease"`；只做限流或权重分配的共享资源可以用默认的 `"stateless"`。pcrawl 不替你改写这个选择。

## 门面矩阵 {#facade-matrix}

每个 (语法, 模式) 组合只接受一个门面家族，不匹配会在 `CrawlerEngine` 构造阶段报 `ConfigError`：

| 语法 | `inline` | `thread` | `process` |
| --- | --- | --- | --- |
| `Spider` | `Purser` | `ThreadPurser` | `ProcessPurser` |
| `SyncSpider` | `SyncPurser` | `SyncThreadPurser` | `SyncProcessPurser` |

`SyncPurser` 自身带有事件循环线程，因此 `inline` 模式下的阻塞蜘蛛也可以使用它。池访问随门面范式：异步门面 `await purser.get_pool(name)`，阻塞门面 `purser.pool(name)`。

## 会话钩子

`open_session`、`close_session`、`session_routes` 全部接收当前语法的上下文（`SpiderContext` 或 `SyncSpiderContext`）：

```python
async def open_session(self, ctx):          # 获取资源、建立浏览器/登录态
async def close_session(self, ctx, reason): # 收尾；reason 说明为何结束会话
async def session_routes(self, ctx):        # 可选：限制该会话能领取的路由
```

- `ctx.session` 是当前 `WorkerSession`；`leases` 字典按池名存放租约，`user` 存放任意会话状态（浏览器对象、登录结果等）；
- `ctx.purser` 就是 `start_resources` 返回的那个门面；异步门面用 `await ctx.purser.get_pool(name)`，阻塞门面用 `ctx.purser.pool(name)`；
- `await ctx.invalidate(outcome)` 标记当前会话不可再用（同步上下文直接调用）；当前 task / request 收尾后 worker 会关闭会话并按 `close_session` 流程回收租约，再开新会话；
- `ctx.worker_id` 可用于租约的 `consumer` 字段。

会话结束时框架调用 `close_session`，随后对 `ctx.session.leases` 中仍持有的租约逐一 `release(outcome=…)`。手动提前归还直接用租约本身：异步钩子写 `await lease.release(outcome=...)`，同步钩子写 `lease.release(outcome=...)`。`release()` 幂等，重复调用或已经因异常回收都不会报错。

`session_routes()` 返回 `set[str]` 或 `None`（任意路由）。返回的路由与 `Task.route` / `Request.route`（默认 `""`）精确匹配；重新建会话后会再次调用。

除租约外，两类状态同样按 worker 会话隔离，都由框架维护：

- **cookie**：`ctx.session.cookies` 是该会话独占的 CookieJar，下载器发请求前自动应用、收到响应后自动回写；`Response.cookies` 只是当前响应的原始 `Set-Cookie` 头元组。会话结束时 jar 随会话丢弃，需要跨会话续用请自行持久化；
- **robots.txt**：每个 worker 自己抓取并缓存（`ROBOTSTXT_OBEY` 默认关闭，`ROBOTSTXT_CACHE_TTL` 默认 `3600` 秒），抓取走同一个下载器，因此会计入会话 cookie 与全局限速。

租约语义不变：cookie 与 robots 只是会话内的附加状态，不影响 `acquire` / `release` / 续租行为。

## 异常驱动的会话管理

pcrawl 不定义资源异常，全部使用 purser 自带异常：

| 情况 | 异常（purser） | 框架动作 |
| --- | --- | --- |
| 暂无可用资源 | `PoolEmpty` / `PoolExhausted` / `QuotaExceeded` / `NoSuitableResource` | 等待后重试打开会话，最多 `resource_retries` 次 |
| 租约丢失 / 过期 / 被撤销 | `LeaseLost` / `LeaseExpired` / `LeaseRevoked` | 回收并重建会话，当前条目原样重新排队，不消耗重试预算 |
| 租约用量到顶 | `LeaseLimitReached` | 以 `QUOTA_EXHAUSTED` 回收会话（资源转入配额耗尽、等待轮换），当前条目重新排队，不消耗重试预算 |
| 资源被封禁 | 由你的代码处理 | 参考下方“封禁资源” |

`resource_retries`（默认 `3`）是单个 worker 连续打开会话失败的上限，不是无限重试。每次失败后等待 0.5 秒；真正的资源排队在 purser 内部完成（`AcquireRequest(timeout=...)` 与池的 `wait_timeout`）。worker 放弃后若运行结束时队列仍有未完成条目，`run()` 抛 `ResourceUnavailable`，不会把积压误报为 `finished`。

### 封禁资源

租约上有两条相关路径：`release(outcome=...)` 只记录这次租约的结果；`await lease.ban(reason=...)` 一步完成三件事——以 `UsageOutcome.BANNED` 归还租约、把资源转为 `BANNED`、撤销该资源上其他仍存活的租约。已归还未租出的令牌同样可以 `ban()`，资源照样退役；资源本身已经是 `BANNED` / `ARCHIVED` 时返回 `False`。

```python
async def start_requests(self, task, ctx):
    lease = ctx.session.leases["account"]
    try:
        yield Item(...)
    except AuthRequired:
        await lease.ban(reason="login rejected")
        await ctx.invalidate(UsageOutcome.BANNED)
```

- `lease.ban(reason=...)` 同时作用于这次租约和资源本身，不需要再摸 `pool.admin`；
- `await ctx.invalidate(...)` 让当前会话在收尾后重建，并从池里拿到新的资源；
- 同步钩子里对应写 `lease.ban(reason=...)`，不加 `await`。

`await ctx.invalidate(outcome)` 不抛异常，适合“不想打断当前回调、但下一次必须换资源”的场景。需要立即中断时，直接 `raise` 任意异常即可按任务/请求重试策略处理；会话回收时仍持有的租约按 `release` 处理，需要连资源一起退役时请先 `ban()`。

### 用量到顶

`await lease.mark_used(n=1)` 在租约上累计用量并返回新值；内嵌模式下它是纯本地计数、不产生 IO，远程模式下经调度进程转发。`use_limit=N` 表示最多成功使用 N 次，第 N+1 次调用抛 `LeaseLimitReached` 且 `used` 不变，引擎会自动以 `QUOTA_EXHAUSTED` 回收会话，当前条目重新排队且不消耗重试预算：

```python
async def parse(self, response, ctx=None):
    lease = ctx.session.leases["account"]
    ...                    # 本次请求消耗了一次账号额度
    await lease.mark_used()  # 超出 use_limit 时抛 LeaseLimitReached，无需自己 try/except
    yield Item(...)
```

- 计数与归还同步：成功的使用逐次记入租约并随 `release()` 上报，资源据此转入 `QUOTA_EXHAUSTED` 并在池内轮换；被拒的那次不计入 `used`；
- 生命周期方法遵循钩子范式：异步钩子里 `mark_used` / `expired` / `renew` / `release` / `ban` 全部 `await`，同步钩子里全部直接调用，只有属性读写保持同步；
- 资源级别的跨会话上限由池的 `usage_quota` 保证：`used_count` 累积到上限后资源不再被分配，`acquire()` 抛 `QuotaExceeded`，由“暂无可用资源”路径等待轮换。

## 自定义资源类型

`upsert()` 既接受 dict，也接受 `purser.core.resource.Resource` 子类实例。自定义类型需要注册配套 adapter，且池的 `kind` 与 `adapter.kind` 一致：

```python
from dataclasses import dataclass
from typing import Annotated

from purser.adapters.base import ResourceAdapter
from purser.core.resource import PayloadField, Resource

from pcrawl import Spider


@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


class DeviceSpider(Spider):
    async def start_resources(self, *, mode):
        if mode == "inline":
            ps = Purser()
        elif mode == "thread":
            ps = ThreadPurser()
        else:
            ps = ProcessPurser()
        await ps.register_adapter(DeviceAdapter())
        pool = await ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
        await pool.upsert(
            [DeviceResource(id="d1", serial="SN-1")],
            import_validate="on_import",
        )
        return ps

    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("device")
        lease = await pool.acquire()
        assert type(lease.resource).__name__ == "DeviceResource"
        ctx.session.leases["device"] = lease
        ctx.session.user["serial"] = lease.payload["serial"]
```

`lease.resource` 在三种模式下都会恢复为 adapter 声明的资源类：

- `inline`：直接复用原对象；
- `thread` / `process`：引擎把 `kind → module:qualname` 传给 worker，由对应的 `worker(...)` 入口注册资源类后按需重建。

因此跨线程/进程时资源类必须可从模块路径导入；不要使用局部类、闭包或不可导入的实例。adapter 带构造参数时，与单独使用 `ProcessPurser` 一样改用 `purser.AdapterSpec.of(AdapterClass, **kwargs)`。

## 跨模式的工作方式

| 模式 | `ctx.purser` 是什么 | 池的用法 |
| --- | --- | --- |
| `inline` | `start_resources` 返回的 `Purser` / `SyncPurser` | 原生池对象 |
| `thread` | `start_resources` 返回的 `ThreadPurser` / `SyncThreadPurser`（同进程，直接交给每个 worker） | 原生池对象，调用可跨线程 |
| `process` | worker 进程内的 `ProcessPurser.worker(address)`（或 `SyncProcessPurser.worker`）句柄 | `RemotePool` / `SyncRemotePool`，与父对象风格一致 |

父进程中的 `ProcessPurser` / `SyncProcessPurser` 负责持有调度进程；引擎把调度地址和池清单（`name → kind`）序列化进 worker，worker 用与父对象同风格的官方 `worker(...)` 入口连接并调用 `ensure_pool(name, kind)` 跟踪父进程已创建的池。关闭时引擎先清理 worker 句柄，再关闭父进程的 purser。`ThreadPurser` 与爬虫同进程，门面直接交给 worker，不需要 handoff。

`RemotePool` 的方法与内嵌池同名同形，全部为 `async`；`SyncRemotePool` 为同步方法。`acquire()` 返回的租约对象字段与内嵌模式一致（`rid`、`payload`、`resource`、`used`、`outcome`）。租约语法跟随钩子范式：异步钩子拿到的是可 `await` 的租约（`Lease` 或 `RemoteLease`），同步钩子拿到的是阻塞租约（`SyncLease` / `SyncRemoteLease`），因此 `await lease.release()` / `lease.release()` 在各自的钩子里都只有一种写法；`ctx.session.release_all()` 由框架内部适配两种形态。

线程模式复用同一进程内的 worker 句柄；purser 客户端按线程持有连接，因此多 worker 并发 acquire 不会被串行化。

## 生命周期

| 阶段 | 框架动作 |
| --- | --- |
| 启动 | 调用 `start_resources(*, mode)`，按 (语法, 模式) 校验门面，必要时等待启动 |
| worker 会话开始 | 构造 `WorkerSession`，调用 `open_session(ctx)` |
| 采集 | worker 直接使用 `ctx.purser` 与 `ctx.session.leases` |
| 会话重建 | `invalidate(...)`、租约丢失或打开会话失败触发 |
| 会话结束 | 调用 `close_session(ctx, reason)`，随后归还全部会话租约并丢弃会话 cookie |
| 关闭 | 清理 worker 句柄，关闭父进程 purser |

`start_resources` 中可以直接 `await` 异步数据源：purser 的 `upsert()` 会自动启动内嵌实例；`ThreadPurser` / `ProcessPurser` 的客户端调用也会在首次使用时启动本地调度。
