# purser 原生集成（设计决策）

本文记录 pcrawl 与 purser 集成方式的最终设计：pcrawl 对 purser 的使用与 purser 单独使用完全一致，不再引入 pcrawl 自己的调度概念。包装层（`PurserRuntime`、`LeaseHandle`、`ManagedPool`、`RemotePool`、`ResourceManager`、`ResourceBackend`）已整体移除；0.4 起门面按 (语法, 模式) 矩阵唯一化。

## 目标与判据

- **结构与行为都不包**：pcrawl 中不出现给 purser 概念改名或加态的类。
- **破坏性改造**：直接删除包装层与调用点改写，不保留兼容别名或过渡壳。
- **判据**：一个抽象是否只是在给 purser 的概念改名/加态？是，删掉；不是（爬虫领域自身概念），保留。

## 资源语义

| 项 | 决策 |
| --- | --- |
| 独占语义 | 按池裁决：账号、代理等需要 worker 级独占的池，建池时显式传 `acquire_mode="lease"`；其余池沿用 purser 默认的 `stateless` |
| 获取等待 | 原生排队由 purser 承担：Spider 在 `open_session` 里用 `AcquireRequest(timeout=...)`、池配置用 `wait_timeout`。pcrawl 不再自己做资源等待，只对 `open_session` 抛出的无资源异常保留一个失败上限 `resource_retries`（默认 3，间隔 0.5 秒），超过后 worker 退出 |
| 续约 | 删除 pcrawl 自建的心跳循环、`lease_lost` 轮询与手动 `renew`，全部交给 purser 的租约生命周期（默认 `lease_ttl / 3`） |

`stateless` 的含义是采样一个资源、不做追踪：不占槽、不写协调层、release 只回写反馈。因此只有不需要独占的池可以使用；账号与代理必须走 `lease`。

## 构造与生命周期

| 项 | 决策 |
| --- | --- |
| 构造权 | 用户在 `start_resources` 钩子中构造与 (语法, 模式) 对应的标准门面，返回给 engine；返回 `None` 表示没有资源 |
| 启停权 | engine 校验 (语法, 模式) 矩阵后调用 `start()`，关闭时调用 `close()` |
| 配置 | `Settings` 不保留任何 purser 构造字段；`purser_mode` 已删除，模式只来自 `CrawlerEngine(mode=...)` 与 CLI `--mode` |
| 钩子契约 | `start_resources(self, *, mode) -> Purser \| ThreadPurser \| ProcessPurser \| Sync* \| None`；不再接收 `ResourceContext` |

```python
class AccountSpider(Spider):
    async def start_resources(self, *, mode):
        if mode == "inline":
            ps = Purser()
        elif mode == "thread":
            ps = ThreadPurser()
        else:
            ps = ProcessPurser()
        await ps.register_adapter(AccountAdapter)
        await ps.create_pool("accounts", "account", acquire_mode="lease")
        await ps.create_pool("tokens", "token")
        return ps
```

门面与 (语法, 模式) 不匹配时，engine 在启动阶段报 `ConfigError`。矩阵见 [语法与执行模式](syntax-and-modes.md)。

## worker 侧访问

| 项 | 决策 |
| --- | --- |
| 句柄注入 | runtime 按 mode 把真 purser 门面挂到 `ctx.purser`：`inline` 使用返回的门面；`thread` 直接使用返回的 `ThreadPurser` / `SyncThreadPurser`（同进程）；`process` 使用官方入口，父对象决定风格——`ProcessPurser` → `ProcessPurser.worker()`，`SyncProcessPurser` → `SyncProcessPurser.worker()`（地址走 `PURSER_LOCAL_SCHEDULER`） |
| 访问方式 | 删除 `ctx.get_pool` / `ctx.get_lease`，业务代码直接 `await ctx.purser.get_pool(name)`（阻塞门面 `ctx.purser.pool(name)`）再 `acquire(...)` |
| 请求级资源 | 删除 `Request.resources` 声明与自动获取，业务代码自行 acquire / release |
| 会话 | `WorkerSession` 保留为精简会话：真 `Lease` 字典、`user` 字段、`invalidate` 与 `release_all`；心跳、`lease_lost`、`lease()` 上下文管理器删除 |
| 会话钩子 | `open_session` / `close_session` 保留，属于爬虫领域概念 |

```python
class AccountSpider(Spider):
    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("accounts")
        session = ctx.session
        session.leases["accounts"] = await pool.acquire(
            AcquireRequest(consumer=ctx.worker_id, timeout=30.0)
        )

    async def close_session(self, ctx, reason):
        await ctx.session.release_all(outcome=UsageOutcome.OK)
```

## 错误与重试

删除 `ResourceOutcome`、`ResourceInvalid`、`ResourceUnavailable`，统一使用 purser 的类型：

| purser 异常 / 动作 | pcrawl 行为 |
| --- | --- |
| `PoolExhausted`、`PoolEmpty`、`QuotaExceeded`、`NoSuitableResource` | 等待后重试打开会话 |
| `LeaseLost`、`LeaseExpired`、`LeaseRevoked` | 立即换资源重试：当前 task/request 直接回队列，不消耗重试预算 |
| `LeaseLimitReached` | 以 `QUOTA_EXHAUSTED` 回收会话，当前条目回队列，不消耗重试预算 |
| 封号 | `await lease.ban(reason=...)`：BANNED 归还 + 资源退役 + 撤销同资源其他租约；配合 `await ctx.invalidate(outcome)` 触发换号 |
| `await ctx.invalidate(outcome)` | 保留为非抛异常路径；`ctx.session.invalidate(outcome)` 为同一动作的会话级入口 |

## 回流 purser 的改动

`ProcessPurser` 与 `SyncProcessPurser` 增加公开的 `resource_types` 属性（内部已计算），engine 用它为 `thread` / `process` 的 worker 句柄声明资源类型。

## 删除清单

- `resources.py` 整份：`PurserRuntime`、`LeaseHandle`、`RemotePool`、`ManagedPool`、`ResourceManager`、`ResourceBackend`、`make_backend`、`_RequestLeaseGroup`；
- `outcomes.py`；
- `ResourceContext`、`Request.resources`、`ctx.get_pool`、`ctx.get_lease`；
- `Settings` 中的 8 个 purser 字段（`purser_storage`、`purser_coordination`、`purser_sqlite_path`、`purser_redis_url`、`purser_start_method`、`lease_ttl`、`resource_wait_timeout` 等）；
- `pcrawl/__init__.py` 中 `LeaseHandle`、`ManagedPool`、`PurserRuntime`、`RemotePool`、`WorkerSession` 的导出。

## 已接受的行为变化

1. 除账号、代理等 `lease` 池外，资源不再有 worker 级独占：两个 worker 可能同时拿到同一个资源。
2. 声明式请求资源消失：依赖 `Request.resources` 自动获取的 Spider 代码必须改写为手动 acquire / release。
3. 存量漂移一并修复：pcrawl 对 purser 的历史改名（如 `import_resources` → `upsert`）在同一变更中修到测试全绿。
