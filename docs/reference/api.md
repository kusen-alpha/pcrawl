# Python API

`pcrawl` 的公开导出以 `pcrawl/__init__.py` 为准。本页给出常用签名与语义；字段默认值以源码为准。

## 引擎

### `CrawlerEngine`

```python
CrawlerEngine(
    spider: type[Spider] | Spider,
    settings: Settings | Mapping[str, Any] | None = None,
    *,
    settings_module: str | ModuleType | None = None,
    task_queue: TaskQueue | None = None,
    request_queue: RequestQueue | None = None,
    signals: SignalManager | None = None,
    stats: Stats | None = None,
)
```

| 属性/方法 | 说明 |
| --- | --- |
| `mode` | 由 Spider 类解析出的 `inline` / `async` / `thread` / `process` |
| `settings` | 合并后的 `Settings` |
| `signals` / `stats` | 引擎级信号与统计 |
| `resources` | 启动后的 `ResourceManager`；未启动为 `None` |
| `scheduler` | `local` 资源后端时的 `LocalScheduler` |
| `run()` | 同步执行，返回 `stats.snapshot()` |
| `run_async()` | 在已有事件循环中执行 |

构造时会完成设置合并、模式解析和 `validate()`；`thread` / `process` 显式使用 `purser_mode="embedded"` 会立即报 `ConfigError`。

## Spider

| 类 | 说明 |
| --- | --- |
| `Spider` | `inline` 基类 |
| `AsyncSpider` | `execution_mode="async"` |
| `MultiThreadSpider` | `execution_mode="thread"`；每个线程独立 Spider |
| `MultiProcessSpider` | `execution_mode="process"`；每个子进程独立 Spider |

钩子详见 [Spider 钩子](spider.md)。`Spider.logger` 返回带 `spider` 字段的 `SpiderLoggerAdapter`。

### `SpiderContext`

```python
SpiderContext(
    spider, settings, session, resources, stats, signals,
    worker_id, runtime, downloader,
)
```

| 成员 | 说明 |
| --- | --- |
| `get_lease(name)` | live `LeaseHandle`；请求级优先，其次会话级 |
| `get_pool(name)` | 会话感知的 `ManagedPool`；管理方法转发底层池，租约方法登记到 session/request |
| `invalidate(outcome)` | 标记会话租约 outcome；当前条目结束后回收会话 |
| `request_leases` | 当前请求的租约快照 |
| `user` | `session.user` 的快捷方式 |

### `RemotePool`

`PurserRuntime.create_pool()` 在 `thread` / `process` 模式返回的原始池。读取与管理方法（`stats()`、`counts()`、`describe()`、`query()`、`get()`、`require()`、`leases()`、`upsert()`、`generate()`、`top_up()`、`ban()` 等）与 `purser.ResourcePool` 同名，全部为 `async`，经本地调度 RPC 执行。`upsert()` / `generate()` 返回 `ImportReport`，资源读取返回 `Resource`，`leases()` 返回租约对象；`kind` / `profile` 从建池信息还原。

原始池上的 `acquire()` / `release()` / `renew()` / `lease()` 不在可移植子集内：local 模式调用会抛 `ConfigError`。回调侧租约请使用 `ctx.get_pool()` 返回的 `ManagedPool`。

### `ManagedPool`

`ctx.get_pool(name)` 的返回值，按 `SpiderContext` 缓存：

```python
await pool.acquire(req=None, **overrides) -> LeaseHandle
await pool.release(lease=None, *, outcome=None, used=None) -> bool
await pool.renew(lease=None) -> bool
await pool.renew(lease=None) -> bool
async with pool.lease(req=None, **overrides) as handle: ...
```

- `acquire()`：当前请求已有 live 请求级租约时复用它；否则获取 session 级租约。
- `release()`：`lease` 省略时请求级优先；请求级租约允许手动释放，之后请求结束时的自动释放为 no-op；会话级租约走 `session.release()`。无租约返回 `True`，外来/未登记 handle 抛 `ConfigError`，`used < 0` 抛 `ConfigError`。
- `renew()`：续租当前 live handle；没有租约返回 `False`。
- `lease()`：请求级租约已存在时 yield 且不提前释放；否则按会话作用域释放。
- `stats()`、`counts()`、`query()`、`get()`、`require()`、`leases()`、`upsert()`、`generate()`、`ban()` 等原样转发底层池。
- `pool.raw` 是底层原始池；`acquire_many()` / `acquire_bundle()` / `release_bundle()` 抛 `ConfigError`；当前 session/request consumer 的 `release_consumer()` 抛 `ConfigError`；对象不可 pickle。
- 回调内动态 `acquire()` 得到 session 级租约；请求级资源仍必须通过 `Request.resources` 声明。

## 数据对象

### `Task`

```python
Task(
    id: str = uuid4().hex,
    route: str = "",
    payload: dict[str, Any] = {},
    priority: int = 0,
    retries: int = 0,
    max_retries: int | None = None,
    created_at: float = time.time(),
)
```

`to_dict()` / `from_dict()` 用于队列序列化。

### `Request`

```python
Request(
    url: str,
    method: str = "GET",
    headers: dict[str, str] = {},
    body: bytes | str | None = None,
    callback: str | Callable | None = None,
    errback: str | Callable | None = None,
    meta: dict[str, Any] = {},
    cb_kwargs: dict[str, Any] = {},
    priority: int = 0,
    dont_filter: bool = False,
    route: str = "",
    resources: dict[str, Any] = {},
    retries: int = 0,
    max_retries: int | None = None,
    parent_task_id: str | None = None,
    id: str = uuid4().hex,
)
```

| 方法 | 说明 |
| --- | --- |
| `copy(**changes)` | 复制并覆盖字段 |
| `to_dict()` / `from_dict()` | 队列序列化；bytes body 会 base64 编码 |

`thread` / `process` 或 Redis 队列要求 `callback` 与 `errback` 是字符串、模块级函数或绑定到 spider 的方法。thread 模式在 claim 后把绑定方法重绑定到执行 worker，process 模式在入队序列化时转换。

### `Response`

| 属性/方法 | 说明 |
| --- | --- |
| `url` / `status` / `headers` / `body` / `request` / `meta` | 原始响应 |
| `text` | 按 `encoding`（默认 UTF-8）解码，错误替换 |
| `json()` | 解析 `text` |
| `ok` | `200 <= status < 400` |
| `selector` | parsel `Selector`，惰性创建 |
| `base_url` | 考虑 `<base href>` 的基准地址 |
| `css(query)` / `xpath(query)` | 选择器快捷方式 |
| `urljoin(url)` | 基于 `base_url` 拼接 |
| `follow(url, callback=None, **kwargs)` | 创建新 `Request`，默认继承当前 callback/meta/cb_kwargs/route/priority |
| `follow_all(urls, callback=None, **kwargs)` | 生成多个 `Request` |

### `RequestFailure`

errback 收到的对象：

```python
RequestFailure(request, exception=None, response=None, retries=0)
```

### `Item`

`dict` 子类；普通 `Mapping` 会在进入 Pipeline 前转为 `Item`。

## 配置

### `Settings`

```python
Settings(**values)
Settings.load(settings_module=None, *, overrides=None, base=None,
              use_env=True, config_file="pcrawl.cfg", search_parents=True)
Settings.from_dict(data)
Settings.from_module(module, *, base=None)
```

| 方法 | 说明 |
| --- | --- |
| `get` / `getint` / `getfloat` / `getbool` / `getlist` / `getdict` | 读取与转换 |
| `set` / `update` / `setdefault` / `setdict` / `setmodule` | 写入并标记显式值 |
| `merge(source, *, label="settings")` | 叠加 `Settings`（仅显式值）或 mapping |
| `explicit_values()` / `to_dict()` | 仅显式覆盖 / 全量 |
| `copy()` / `replace(**changes)` | 复制 |
| `validate()` | 枚举与数值校验 |

字段与别名见 [配置项](configuration.md)。

## 资源

### `PurserRuntime`

`start_resources(purser_runtime[, ctx])` 收到的门面，构造由引擎完成。它是 pcrawl 的选择器，不是 purser 自带类型；未声明池时解析为 `off` 且不导入 purser：

```python
purser_runtime.register_adapter(adapter)
purser_runtime.create_pool(name, kind, *, config=None, profile=None, **overrides) -> ResourcePool | RemotePool
purser_runtime.ensure_pool(name, kind, *, config=None, profile=None, **overrides)
purser_runtime.get_pool(name, *, default=...)
purser_runtime.pools        # Mapping[str, Pool] 只读快照
purser_runtime.get_pool_names()
```

- `register_adapter()` 可在建池前后调用；已在运行的后端会立即收到 adapter。local 模式要求 adapter 可导入，带参数的实例用 `purser.AdapterSpec.of(...)`；
- `create_pool()` / `ensure_pool()` / `get_pool()` / `pools` 与 purser 对齐，返回值就是**原始池对象**，后续直接用 `pool.upsert()`、`pool.stats()` 等池方法；租约应通过 `ctx.get_pool()` / `session.acquire()` / `Request.resources` 获取；
- `overrides` 直接传给 `Purser.create_pool`，`lease_ttl` 未指定时使用 `Settings.lease_ttl`；
- 后端在首次声明池时按执行模式延迟创建；没有池时保持 `off`。

### 池对象

| 模式 | `create_pool()` 返回 |
| --- | --- |
| `inline` / `async` | 原生 `purser.ResourcePool` |
| `thread` / `process` | `RemotePool`，经本地调度 RPC 执行同名读取与管理方法 |

`upsert()` / `generate()` 在两种模式下都返回 purser 的 `ImportReport`：`imported`、`updated`、`skipped`、`errors`、`validation`、`batch_id`，以及只读 `total`。

`RemotePool` 的 `get()` / `require()` / `query()` 返回 `Resource`，`leases()` 返回与 embedded 同字段的租约对象，`kind` / `profile` 属性从建池信息还原。local 模式读取的是 describe 快照，payload 默认脱敏。`counts(by_name=True)` 在两种模式下都返回字符串 key。

原始池对象上的 `acquire()` / `release()` / `renew()` / `lease()` 不属于可移植子集；local 模式会抛 `ConfigError`，embedded 模式保留原生方法但绕过 pcrawl 托管生命周期。回调侧租约入口是 `ctx.get_pool()` 返回的 `ManagedPool`；`create_pool()` / `ResourceManager.pool()` 仍返回原始池。

### `LeaseHandle`

| 属性/方法 | 说明 |
| --- | --- |
| `name` / `pool` / `token` / `resource_id` | 租约标识 |
| `payload` | 资源 payload 的副本 |
| `resource` | 后端恢复的资源对象 |
| `consumer` / `slots` / `priority` | 租约归属与并发信息 |
| `started_at` / `expires_at` / `heartbeat_at` | 租约时间戳 |
| `trace_id` / `target` | 透传字段 |
| `tags` / `used` / `outcome` / `released` | 状态 |
| `expired(now=None)` | 是否已过期 |
| `mark_used(count=1)` | 累加使用次数，超 `use_limit` 抛 `ResourceInvalid` |
| `set_outcome(outcome)` | 设置归还 outcome，接受 `ResourceOutcome` / `UsageOutcome` / 字符串 |
| `renew()` | 手动续租，返回是否成功 |
| `release(outcome=None, used=None)` | 归还租约，幂等 |

### `WorkerSession`

| 方法 | 说明 |
| --- | --- |
| `get(name)` / `session[name]` / `name in session` | 访问租约 |
| `acquire(pool, req=None, **overrides)` | 获取 session 租约；`req` 接受 `AcquireRequest` / mapping |
| `lease(pool, req=None, **overrides)` | 异步上下文管理器；退出时释放，已持有的池不会提前释放 |
| `release(name, outcome=None, used=None)` | 释放单个租约 |
| `release_all(outcome=None)` | 停止心跳并按序释放全部租约 |
| `invalidate(outcome)` | 标记会话全部租约为该 outcome，并请求回收会话 |
| `invalidated` / `lease_lost` | 会话失效标记；worker 在安全点重建会话 |
| `start_heartbeat(interval)` / `stop_heartbeat()` | 手动控制心跳 |

### `ResourceOutcome`

| 值 | 含义 |
| --- | --- |
| `OK` | 正常使用 |
| `CAPTCHA` | 遇到验证码 |
| `RATE_LIMITED` | 被限流 |
| `BANNED` | 被封禁 |
| `TIMEOUT` | 资源侧超时 |
| `NETWORK_ERROR` | 网络失败（默认失败 outcome） |
| `QUOTA_EXHAUSTED` | 使用次数耗尽 |
| `PREEMPTED` | 被抢占 |

请求级租约覆盖下载、callback / errback 和 yield 结果处理（含 Pipeline）。下载成功默认 `OK`，下载异常默认 `NETWORK_ERROR`；`LeaseHandle.set_outcome()` 显式设置优先于请求级默认值。可写 `request.meta["pcrawl_resource_outcome"]` 设置该请求的默认 outcome，支持枚举值或字符串。

## 队列

| 类 | 用途 |
| --- | --- |
| `TaskQueue` / `RequestQueue` | 抽象接口：`open` / `close` / `put` / `claim` / `ack` / `nack` / `size` |
| `MemoryTaskQueue(poll_interval=0.05, order="fifo")` | 进程内任务队列 |
| `MemoryRequestQueue(poll_interval=0.05, order="fifo", dedup_ttl=0.0)` | 进程内请求队列 |
| `SharedMemoryTaskQueue(...)` | Manager 共享任务队列 |
| `SharedMemoryRequestQueue(...)` | Manager 共享请求队列 |
| `RedisTaskQueue(settings)` | Redis 任务队列 |
| `RedisRequestQueue(settings)` | Redis 请求队列 |

`claim(routes=None, timeout=0.0)` 返回条目或 `None`；`put` 返回 `False` 表示被去重过滤。

## 观测

### `Stats`

`inc(key, value=1)` / `set(key, value)` / `get(key, default=0)` / `snapshot()` / `merge(values)`。

### `SignalManager`

`connect(signal, handler)` / `disconnect(signal, handler)` / `send(signal, **kwargs)`。信号常量与参数见 [信号与统计](../guides/observability.md)。

## 日志

### `configure_logging(settings=None, *, install_root_handler=None)`

按 `LOG_*` 配置安装日志：`dictConfig` 设置第三方 logger 级别，root handler 按 `LOG_ENABLED` / `LOG_FILE` / `LOG_LEVEL` 选择；`install_root_handler=None` 时读取 `LOG_INSTALL_ROOT_HANDLER`。重复调用会先移除上次安装的 handler。

```python
from pcrawl import CrawlerEngine, configure_logging

engine = CrawlerEngine(MySpider)
configure_logging(engine.settings)
```

### `LogFormatter`

请求级日志格式化器：`crawled(request, response, spider)` 返回 DEBUG 记录，`dropped(request, exception, response, spider)` 返回 WARNING 记录。类路径由 `LOG_FORMATTER` 配置，自定义实现需提供同名方法。

### `SpiderLoggerAdapter`

`logging.LoggerAdapter` 子类，把 `{"spider": name}` 合入 `extra`，供 `Spider.logger` 使用。

### `log_stats(stats, spider=None)`

按当前计数输出一行 INFO 统计，引擎在 `STATS_INTERVAL > 0` 时周期调用。

## 错误

`PcrawlError` 及其子类、outcome 与重试映射见 [错误处理](errors.md)。
