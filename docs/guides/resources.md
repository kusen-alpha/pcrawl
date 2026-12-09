# 资源会话

pcrawl 只托管 purser 租约，不内置任何资源类型。账号、代理、浏览器、设备都由你的 `Spider` 子类通过 purser 原生 API 声明和使用。

把 `purser_runtime` 当成已经构造好的 `Purser` 用即可。与原生 purser 用法只有三处差异：

| 原生 purser | pcrawl |
| --- | --- |
| `Purser(...)`、`await start()`、`await close()` | 引擎按 `purser_mode` 代管 |
| `await pool.acquire(...)` | `await session.acquire(池名, req)`、`Request(resources={池名: req})`，或回调里 `await ctx.get_pool(池名).acquire(...)`；不要直接调用 `create_pool()` 返回的原始池的租约方法 |
| `Purser` 自带类型 | `purser_runtime` 是 pcrawl 的选择器，不提供 `acquire` |

其余完全一致：`register_adapter()`、`create_pool()`、`ensure_pool()`、`get_pool()` / `get_pool_names()` 与 purser 同名，只读属性 `pools` 返回已注册池的映射快照；`create_pool()` 直接返回原始池对象，后续用 `pool.upsert()`、`pool.stats()`、`pool.ban()` 等池方法。pcrawl 根据执行模式在背后选择进程内 `Purser` 或 `ProcessPurser`（父进程调度进程），Spider 代码不需要分支。

资源分成两层：

- **provisioning**：在 `start_resources(purser_runtime)` 中注册 adapter、建池、导入记录；
- **leasing**：在 `open_session` 中用 `session.acquire()` / `ctx.get_pool().acquire()` 按会话获取，或写在 `Request.resources` 中按请求获取。

## 不需要资源时

不实现 `start_resources`、也不调用 `create_pool` 时，`purser_mode="auto"` 会把后端切到 `off`：

- 不启动 `Purser` / `ProcessPurser`；
- 不连接 purser，也不导入 purser；
- 四种执行模式都按普通 HTTP 采集运行。

不要在 Spider 上再写 `resources = {...}`：该写法已删除，引擎会直接报 `ConfigError`。

## 声明资源

```python
from pcrawl import AsyncSpider, Item, Settings, Task
from purser import AcquireRequest


class AccountSpider(AsyncSpider):
    custom_settings = Settings(workers=2, resource_wait_timeout=5)

    async def start_resources(self, purser_runtime):
        account = purser_runtime.create_pool("account", "account", config={"max_slots": 1})
        await account.upsert(
            [
                {"id": "a1", "username": "u1"},
                {"id": "a2", "username": "u2"},
            ],
            import_validate="on_import",
        )

    def start_tasks(self):
        for index in range(10):
            yield Task(payload={"query": f"item-{index}"})

    async def open_session(self, session):
        account = await session.acquire(
            "account",
            AcquireRequest(use_limit=10, timeout=5),
        )
        session.user["account"] = account.payload

    def start_requests(self, task, ctx):
        ctx.get_lease("account").mark_used()
        yield Item(query=task.payload["query"], account=ctx.user["account"]["username"])
```

`create_pool()` 的参数就是 `Purser.create_pool()` 的参数：`name`、`kind`、`config`、`profile` 以及任意池配置覆盖项，返回的是**池对象**：

```python
proxy = purser_runtime.create_pool(
    "proxy",
    "proxy",
    config={"max_slots": 20},
    profile="validated",
    lease_ttl=120,
)
await proxy.upsert(records, import_validate="on_import")
```

- `inline` / `async`：返回原生 `purser.ResourcePool`；
- `thread` / `process`：返回 `RemotePool`，经本地调度 RPC 执行同名读取与管理方法；
- 两种模式返回的 `ImportReport`、资源对象和租约对象同形，`upsert()` 不再返回 dict。

pcrawl 建池时默认 `acquire_mode="lease"`：会话续租、`release_all` 的结果回传、`use_limit` 记账和 `pool.leases()` 视图都依赖 purser 的可追踪租约。显式在 `config` 或覆盖参数里写 `acquire_mode="stateless"`，或使用 `one_shot` 这类自带模式选择的 profile 时，按你的选择运行，但上述按租约记账的行为不再保证。

`RemotePool` 的可移植子集是读取与管理面：`stats()`、`counts()`、`describe()`、`query()`、`get()`、`require()`、`leases()`、`upsert()`、`generate()`，以及 `ban()` / `top_up()` / `reconfigure()` 等管理方法。`upsert()` / `generate()` 返回 `ImportReport`，`get()` / `require()` / `query()` 返回 `Resource`，`leases()` 返回与 embedded 同字段的租约对象。查询状态分布时统一写 `await pool.counts(by_name=True)`，两种模式都得到字符串 key。

`create_pool()` 返回的**原始池**上的 `acquire()` / `release()` / `renew()` / `lease()` **不属于可移植子集**：local 模式会抛出 `pcrawl.ConfigError`；embedded 模式虽保留原生方法，但绕过 pcrawl 的托管生命周期。回调侧请用 `ctx.get_pool(name)` 返回的 `ManagedPool`：它转发读取与管理方法，并把租约方法登记到当前 session / request。`create_pool()` 的返回值只用于 provisioning 和池管理，不用于租约获取。

local 模式的读取结果是调度器返回的 describe 快照，payload 默认脱敏（`"***"`）；需要真实 payload 时以租约上的 `LeaseHandle.payload` 为准。

purser 的异常在池方法中按本地异常类型抛出；租约获取统一转换为 pcrawl 的 `ResourceUnavailable`（保留 `__cause__`），资源失效统一转换为 `ResourceInvalid`。`ResourceOutcome` 与 `purser.UsageOutcome` 的值一致，`set_outcome()` / `release(outcome=...)` 两种枚举和字符串都接受。

| 对象 | 作用 |
| --- | --- |
| `PurserRuntime` | `start_resources` 收到的门面；负责 adapter、建池、取池 |
| 原始池对象 | `create_pool()` 的返回值；原生 `ResourcePool` 或 `RemotePool`，用于 provisioning/查询/运维 |
| `ManagedPool` | `ctx.get_pool()` 的返回值；会话感知池门面，租约方法自动登记到 session/request |
| `WorkerSession.acquire()` / `WorkerSession.lease()` | 获取 session 级租约；后者限定作用域 |
| `Request.resources` | 声明 request 级租约 |

容器级方法与 `Purser` 对齐：`create_pool()` 严格新建、`ensure_pool(name, kind, ...)` 幂等取或建、`get_pool(name, *, default=...)` 只读（缺池时传了 `default` 返回它，否则抛 `PoolNotFound`）、`pools` 返回 `Mapping[str, Pool]` 快照、`get_pool_names()` 返回池名列表。

后端参数不再写在资源声明里，改用 `Settings`：

| 设置 | 默认 | 说明 |
| --- | --- | --- |
| `purser_mode` | `auto` | `auto` / `off` / `embedded` / `local` |
| `purser_storage` | `memory` | `memory` / `sqlite` / `mysql` |
| `purser_coordination` | `memory` | `memory` / `redis` |
| `purser_sqlite_path` | `None` | `storage="sqlite"` 时的数据库路径 |
| `purser_redis_url` | `None` | `coordination="redis"` 时的连接地址 |
| `purser_start_method` | `spawn` | `LocalScheduler` 的进程启动方式 |

## 两种租约作用域

### session 级

session 租约在 `open_session` 中显式获取，会话结束时由框架释放：

```python
async def open_session(self, session):
    account = await session.acquire("account", AcquireRequest(use_limit=10))
    session.user["client"] = create_client(account.payload)

def close_session(self, session, reason):
    session.user["client"].close()
    session.user.clear()
```

`session.acquire(pool, req=None, **overrides)` 的第二个参数与 purser 的 `pool.acquire(pool, req)` 同名：

- `purser.AcquireRequest`；
- 等价的普通 mapping，例如 `{"tags": ["cn"], "use_limit": 10}`；
- `None` 加关键字覆盖，例如 `await session.acquire("account", use_limit=10)`。

`consumer` 由 pcrawl 按 `worker_id:session_id` 注入，不需要自己填写。重复获取同一个池会返回同一个租约。

不打算持有到会话结束时，用 `session.lease()` 限定作用域，语义与 `pool.lease()` 一致：

```python
async def open_session(self, session):
    async with session.lease("account", AcquireRequest(use_limit=1)) as account:
        session.user["probe"] = await probe(account.payload)
```

块结束后租约立即归还并从 `session.leases` 移除；如果该池在进入前已经持有，则原样复用且不会提前释放。

- `session.user` 是会话本地状态容器；`thread` / `process` 模式下每个 worker 有独立 Spider 实例，Spider 属性是 worker 本地状态，跨 worker 不共享。
- 会话租约由框架按 `max(0.1, lease_ttl / 3)` 自动续租；`LeaseHandle.renew()` 或 `await ctx.get_pool(name).renew()` 可手动续租。
- `use_limit` 超限抛 `ResourceInvalid(QUOTA_EXHAUSTED)`，当前会话释放并按任务重试策略处理。

### request 级

请求级租约写在 `Request.resources`，key 是池名，value 是 `AcquireRequest` 或等价 mapping：

```python
from pcrawl import Request
from purser import AcquireRequest


class ProxySpider(AsyncSpider):
    def start_requests(self, task, ctx):
        yield Request(
            url=task.payload["url"],
            resources={"proxy": AcquireRequest(tags=["residential"])},
        )
```

框架获取租约后调用 `Spider.bind_resource(request, name, handle, ctx)`。默认把 **JSON 安全** 的快照放进 `request.meta["pcrawl_resources"][name]`：

```python
{"resource_id": "...", "payload": {...}, "tags": ["..."]}
```

快照会随 `Response.follow()` 复制、随请求队列序列化，因此不会携带活的 lease 或资源对象。需要在回调、errback、中间件和 Pipeline 里操作资源时，用 `ctx.get_lease(name)` 取当前请求的 live `LeaseHandle`（请求级优先，其次会话级）。也可以重写 `bind_resource` 追加代理字段等自定义结构。

请求级租约从下载开始一直持有到 **callback / errback / yield 结果处理结束**（含 Pipeline），之后归还。请求级获取失败与 session 级一致，统一抛出 `pcrawl.ResourceUnavailable`：

```python
async def parse(self, response, ctx):
    lease = ctx.get_lease("proxy")          # 还活着
    lease.mark_used()                        # 计入 use_limit
    lease.resource.do_something()            # 用户资源实体
    lease.set_outcome(ResourceOutcome.RATE_LIMITED)  # 显式结果优先
    yield Item(...)
```

outcome 规则：

- 默认 `OK`；
- 下载阶段异常或未被恢复的下载器中间件异常默认 `NETWORK_ERROR`；
- 回调/中间件里调用 `handle.set_outcome(...)` 后，归还时不会被请求级默认值覆盖；
- 也可以在 `request.meta["pcrawl_resource_outcome"]` 写入本次请求的默认 outcome。

支持的值见 [ResourceOutcome](../reference/api.md#resourceoutcome)。

### 采集期访问池（ManagedPool）

`ctx.get_pool(name)` 返回 `ManagedPool`。读取、查询和运维方法原样转发到底层池；租约方法则登记到当前 session / request：

```python
async def parse(self, response, ctx):
    pool = ctx.get_pool("proxy")
    stats = await pool.stats()
    rows = await pool.leases()
    await pool.top_up("p1", amount=100)
```

| 调用 | 行为 |
| --- | --- |
| `await pool.acquire(...)` | 当前请求已有 live 请求级租约时直接返回它；否则获取 session 级租约 |
| `await pool.release(...)` | `lease` 省略时请求级优先；请求级/会话级租约都会按 pcrawl 记账释放 |
| `await pool.renew()` | 续租当前 live 租约；没有租约返回 `False` |
| `async with pool.lease(...)` | 请求级租约已存在时原样 yield 且不提前释放；否则按会话作用域释放 |
| `pool.stats()` / `counts()` / `query()` / `get()` / `ban()` / ... | 原样转发；embedded 与 local 同名同形 |

- 回调里动态 `pool.acquire()` 得到的是**会话级**租约；请求级资源仍必须在 `Request.resources` 中声明，不能追溯绑定到已开始的请求。
- 请求级租约允许手动 `pool.release()`：资源会提前归还，请求结束时的自动释放因 `LeaseHandle.release()` 幂等而变成 no-op。请在手动释放前设置 outcome；释放后 `ctx.get_lease(name)` 不再返回该租约（没有会话租约时会抛 `KeyError`）。
- 一个池在一个 scope 内只跟踪一个租约；`acquire_many()` / `acquire_bundle()` / `release_bundle()` 会抛 `ConfigError`。
- `pool.raw` 是底层原始池，供 `isinstance` 或高级读取使用；不要在原始池上直接获取/释放租约。
- `ManagedPool` 是 worker-local 对象，不可 pickle。

## 自定义资源类型

`upsert()` 既接受 dict，也接受 `purser.core.resource.Resource` 子类实例。自定义类型需要注册配套 adapter，且池的 `kind` 与 `adapter.kind` 一致：

```python
from dataclasses import dataclass
from typing import Annotated

from pcrawl import AsyncSpider
from purser.adapters.base import ResourceAdapter
from purser.core.resource import PayloadField, Resource


@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


class DeviceSpider(AsyncSpider):
    async def start_resources(self, purser_runtime):
        purser_runtime.register_adapter(DeviceAdapter())
        device = purser_runtime.create_pool("device", "device", config={"max_slots": 1})
        await device.upsert(
            [DeviceResource(id="d1", serial="SN-1")],
            import_validate="on_import",
        )

    async def open_session(self, session):
        device = await session.acquire("device")
        assert type(device.resource).__name__ == "DeviceResource"
        session.user["serial"] = device.payload["serial"]
```

`LeaseHandle.resource` 在四种模式下都会恢复为 adapter 声明的资源类：

- `inline` / `async`：embedded purser 直接复用原对象；
- `thread` / `process`：框架通过 `adapter.resource_class` 注册类型，按 `module:qualname` 在 worker 内重建。

`register_adapter()` 不再强制先于 `create_pool()`：后端已启动时会直接转发给活动的 `Purser` / `ProcessPurser`。不过在 `thread` / `process` 模式下，adapter 必须能以导入路径重建，带构造参数的实例请改用 `purser.AdapterSpec.of(AdapterClass, **kwargs)`，与 purser 的 `ProcessPurser` 规则一致；局部类、闭包或不可导入实例会在跨进程注册时报 `ConfigError`。

进程模式要求资源类可从模块路径导入。未注册的 kind 才会退回通用 `Resource`，此时以 `LeaseHandle.payload` 为准；已注册类型构造失败会直接报错而不是静默降级。adapter 本身也应使用可导入的类或字符串路径。

## 资源的生命周期

| 阶段 | 框架动作 |
| --- | --- |
| 启动 | 调用 `start_resources`；注册 adapter、创建池、导入记录 |
| worker 会话开始 | 构造 `WorkerSession`，调用 `open_session`；Spider 在其中 `acquire` |
| 请求前 | 获取 `request.resources`，调用 `bind_resource`；live handle 挂到 ctx |
| 请求结束 | 在 callback / errback / yield 处理结束后按 outcome 释放 request 级租约 |
| 会话结束 | 调用 `close_session`，随后释放全部 session 级租约 |
| 关闭 | 关闭后端、调度器和队列 |

如果在 `open_session` 中确认资源不可用，抛 `ResourceInvalid(outcome)`，框架会用该 outcome 归还租约并重建会话。不想打断当前流程时也可以只调用 `ctx.invalidate(outcome)`：当前条目收尾后自动回收会话。心跳续租被后端拒绝（租约被撤销、TTL 过期、`use_limit` 用尽）时会话同样会被回收，`close_session` 的 `reason` 为 `lease_lost`。

## 后端选择

| 模式 | `purser_mode="auto"` 的结果 |
| --- | --- |
| `inline` / `async` | `embedded`：进程内 `Purser`（`EmbeddedPurser` 是其别名） |
| `thread` / `process` | `local`：父进程 `ProcessPurser`（内部调度进程），worker 通过 IPC 连接 |
| 没有创建池 | `off`：不启动后端 |

显式设置 `purser_mode="embedded"` 时，`thread` / `process` 会在构造阶段报错；这是有意的 fail-fast。普通项目保持 `auto` 即可。

`start_resources` 中的 `upsert()` 会自动启动 embedded `Purser`，因此导入不需要等引擎显式启动后端。需要在导入前读取数据库或动态生成数据时，直接在 `start_resources` 中 `await` 即可：

```python
async def start_resources(self, purser_runtime):
    account = purser_runtime.create_pool("account", "account", config={"max_slots": 1})
    await account.upsert(
        await fetch_accounts_from_api(),
        import_validate="on_import",
    )
```
