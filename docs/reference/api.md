# Python API

`pcrawl` 的公开导出以 `pcrawl/__init__.py` 为准。本页给出常用签名与语义；字段默认值以源码为准。

## 引擎

### `CrawlerEngine`

```python
CrawlerEngine(
    spider: type[Spider] | Spider,
    settings: Settings | Mapping[str, Any] | None = None,
    *,
    mode: str | None = None,
    settings_module: str | ModuleType | None = None,
    spider_args: Mapping[str, Any] | None = None,
    task_queue: TaskQueue | None = None,
    request_queue: RequestQueue | None = None,
    signals: SignalManager | None = None,
    stats: Stats | None = None,
)
```

| 属性/方法 | 说明 |
| --- | --- |
| `mode` | 执行模式：`inline` / `thread` / `process`；`workers` 来自 `Settings` |
| `syntax` | 蜘蛛语法：`async` / `sync`，由基类决定 |
| `settings` | 合并后的 `Settings` |
| `signals` / `stats` | 引擎级信号与统计 |
| `purser` | `start_resources` 返回的 purser 实例；运行结束后置回 `None` |
| `run()` | 同步执行，返回 `stats.snapshot()` |
| `run_async()` | 在已有事件循环中执行 |

构造时会完成设置合并、模式解析、蜘蛛钩子复核与组件校验；语法与模式不符、门面不匹配、定义已退役的 `settings` / `resources` 类属性都会立即报 `ConfigError`。`Settings` 中的 `MODE` / `PCRAWL_MODE` 与小写 `purser_mode` 一律拒绝。

`spider_args` 交给 Spider 构造函数，等价 Scrapy 的 `CrawlerProcess.crawl(MySpider, **kwargs)`：父实例与 `thread` / `process` 模式下每个 worker 的新实例都收到同一份参数。只接受 Spider 类；传入实例时再给 `spider_args` 会报 `ConfigError`。`process` 模式下参数需要可 pickle。

- 仅在主线程安装 `SIGINT` / `SIGTERM` / `SIGBREAK` 处理器：收到信号后置停止事件，关闭原因记为 `"shutdown"`，并在 worker 退出时把在途条目 `nack` 回队列；
- `process` 模式下 worker 进程异常退出且重启次数未超过 `WORKER_RESTART_LIMIT`（默认 `1`）时会重启该 worker，并立即回收它遗留的在途条目；超限后以 `WorkerError` 结束运行。

## Spider

| 类 | 语法 | 说明 |
| --- | --- | --- |
| `Spider` | `async` | 异步钩子（`async def` / 异步生成器） |
| `SyncSpider` | `sync` | 阻塞钩子（`def` / 生成器） |

两种基类都能运行在 `inline` / `thread` / `process` 三种模式下，模式由 `CrawlerEngine(..., mode=...)` 决定。钩子详见 [Spider 钩子](spider.md)。`Spider.logger` 返回带 `spider` 字段的 `SpiderLoggerAdapter`。

### `SpiderContext` / `SyncSpiderContext`

```python
SpiderContext(
    spider, settings, session, purser, stats, signals,
    worker_id, runtime, downloader,
)
```

| 成员 | `SpiderContext`（async） | `SyncSpiderContext`（sync） |
| --- | --- | --- |
| `purser` | 异步门面；`await ctx.purser.get_pool(name)` | 阻塞门面；`ctx.purser.pool(name)` |
| `invalidate(outcome)` | `await ctx.invalidate(outcome)` | `ctx.invalidate(outcome)` |

两个上下文其余成员完全一致：

| 成员 | 说明 |
| --- | --- |
| `session` | 当前 `WorkerSession`；seed 阶段为 `None` |
| `user` | `session.user` 的快捷方式；无会话时访问会报 `ConfigError` |
| `settings` / `stats` / `signals` / `worker_id` / `runtime` / `downloader` | 与其名字对应的入口 |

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

`callback` 与 `errback` 可为字符串、模块级函数、绑定到 spider 的方法，或它们的 `functools.partial`。`thread` 模式在 claim 后把绑定方法与 partial 转换成可解析形式并重绑定到执行 worker；`process` 模式在入队序列化时完成转换，lambda、局部函数和可调用对象在此时报 `ConfigError`。

### `Response`

| 属性/方法 | 说明 |
| --- | --- |
| `url` / `status` / `headers` / `body` / `request` / `meta` | 原始响应 |
| `encoding` | 响应编码；`None` 时按 UTF-8 解码 |
| `cookies` | 本次响应的原始 `Set-Cookie` 头字符串元组（`tuple[str, ...]`，默认空元组） |
| `text` | 按 `encoding`（默认 UTF-8）解码，错误替换 |
| `json()` | 解析 `text` |
| `ok` | `200 <= status < 400` |
| `selector` | parsel `Selector`，惰性创建 |
| `base_url` | 考虑 `<base href>` 的基准地址 |
| `css(query)` / `xpath(query)` | 选择器快捷方式 |
| `urljoin(url)` | 基于 `base_url` 拼接 |
| `follow(url, callback=None, **kwargs)` | 从当前请求复制出新 `Request`（沿用 headers/errback/meta/cb_kwargs/route/priority/max_retries），method 为 GET、重试计数归零、生成新 id |
| `follow_all(urls, callback=None, **kwargs)` | 生成多个 `Request` |

`Response.cookies` 只包含当前响应带回的 `Set-Cookie` 头原文：不包含会话此前累积的 cookie，也不提供按键取值。真正参与后续请求的是会话级 CookieJar（`ctx.session.cookies`），由下载器在每次请求时统一应用，详见 [资源会话](../guides/resources.md)。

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

pcrawl 不导出任何资源包装类型；资源 API 全部来自 purser：

| 对象 | 来源 | 说明 |
| --- | --- | --- |
| `Purser` / `SyncPurser` | `purser` | `inline` 模式使用的进程内门面，异步 / 阻塞各一 |
| `ThreadPurser` / `SyncThreadPurser` | `purser` | `thread` 模式的门面 |
| `ProcessPurser` / `SyncProcessPurser` | `purser` | `process` 模式的门面；worker 侧用 `worker(address)` 入口连接 |
| `ResourcePool` / `RemotePool` / `SyncRemotePool` | `purser` | `get_pool()` / `pool()` 的返回值；`RemotePool` 全为 `async`，`SyncRemotePool` 为同步 |
| `Lease` / `StatelessLease` / `RemoteLease` / `SyncRemoteLease` | `purser` | `pool.acquire()` 的返回值；`payload`、`resource`、`rid`、`used`、`outcome`、`mark_used(...)`、`renew(...)`、`release(...)`、`ban(reason=...)` |
| `AcquireRequest` / `UsageOutcome` | `purser` | 获取参数与归还结果枚举 |
| 资源异常 | `purser` | `PoolEmpty`、`PoolExhausted`、`QuotaExceeded`、`NoSuitableResource`、`LeaseLost`、`LeaseExpired`、`LeaseRevoked`、`LeaseLimitReached` 等 |

pcrawl 侧的约定：

- `start_resources(*, mode)` 返回的门面必须匹配 (语法, 模式) 矩阵，否则引擎抛 `ConfigError`；无资源需求返回 `None`；
- 异步门面（`Purser` / `ThreadPurser` / `ProcessPurser`）用 `await purser.get_pool(name)` 取池，阻塞门面（`SyncPurser` / `SyncThreadPurser` / `SyncProcessPurser`）用 `purser.pool(name)`；
- 租约生命周期（`mark_used` / `renew` / `release` / `ban`）都在租约本身上完成，与所属钩子同范式：异步钩子全部 `await`，同步钩子全部直接调用；
- 需要框架代管的租约放入 `ctx.session.leases`，会话结束时自动 `release`；
- 引擎识别 purser 的“无资源”异常做打开会话重试，识别“租约丢失”异常做会话重建；不转换异常类型。

详见 [资源会话](../guides/resources.md)。

### `WorkerSession`

| 方法 | 说明 |
| --- | --- |
| `id` / `worker_id` | 会话与 worker 标识 |
| `leases` / `user` | 池名 → 租约；会话本地状态 |
| `cookies` | 会话级 `CookieJar`；由下载器读写，随会话销毁而丢弃 |
| `await release_all(*, outcome=None)` | 释放全部租约；单个失败只记日志 |
| `invalidate(outcome)` | 标记会话失效，当前条目收尾后重建 |
| `invalidated` / `outcome` | 失效标记与回收原因 |

## 队列

| 类 | 用途 |
| --- | --- |
| `TaskQueue` / `RequestQueue` | 抽象接口：`open` / `close` / `put` / `claim` / `ack` / `nack` / `heartbeat` / `size` |
| `MemoryTaskQueue(poll_interval=0.05, order="fifo", dedup_ttl=0.0, dedup_capacity=1_000_000)` | 进程内任务队列，`dedup_ttl > 0` 时启用 Task 指纹去重 |
| `MemoryRequestQueue(poll_interval=0.05, order="fifo", dedup_ttl=86400.0, dedup_capacity=1_000_000)` | 进程内请求队列，带指纹去重 |
| `SharedMemoryTaskQueue(tasks, lock, poll_interval=0.05, order="fifo", *, dedup=None, dedup_ttl=0.0, dedup_capacity=1_000_000, ...)` | `multiprocessing.Manager` 共享任务队列，`process` 模式使用；`dedup` 为共享指纹表 |
| `SharedMemoryRequestQueue(requests, lock, dedup, poll_interval=0.05, order="fifo", *, dedup_ttl=86400.0, dedup_capacity=1_000_000, ...)` | Manager 共享请求队列，指纹表同样由 `Manager` 保存 |

| 方法 | 说明 |
| --- | --- |
| `put(task)` | 任务入队；返回 `False` 表示被 Task 指纹去重过滤 |
| `put(request, *, skip_dedup=False)` | 请求入队；返回 `False` 表示被指纹去重过滤 |
| `claim(routes=None, timeout=0.0)` | 领取一条或返回 `None`；`timeout=0` 为非阻塞 |
| `ack(item)` | 处理完成，移出在途表 |
| `nack(item, delay=0.0)` | 退回队列；`delay > 0` 进入延迟队列 |
| `heartbeat(ids)` | 续期在途条目的 deadline（共享内存队列） |
| `size()` | 未完成条目数，包含在途条目 |
| `ready_size()` | 尚未领取的条目数，不含在途条目；背压使用该指标 |
| `claimed_count()` | 累计领取成功次数（单调递增），供背压判断是否有人在消费 |

投递语义为 **at-least-once**：同一条 task/request 可能被执行多次，业务侧需保证幂等。共享内存队列把在途条目放进 `Manager` 字典并记录 deadline，心跳停止或 worker 崩溃后条目会被重新入队；内存队列的 `ack` / `heartbeat` 为空操作，重投只能由 `nack` 触发。

`request_high_watermark > 0` 时，生产新请求前若就绪条目达到高水位，worker 会暂停生产；每次暂停都会观察 `claimed_count()`，若一个轮询周期内没有新的领取（说明没有兄弟 worker 在腾空间）就恢复生产，避免所有 worker 同时生产导致队列无人消费的死锁。单 worker 模式生产者即消费者，该阀门自动跳过。

请求去重由 `REQUEST_DEDUP_TTL`（默认 `86400.0` 秒，`<= 0` 表示不按时间过期）与 `REQUEST_DEDUP_CAPACITY`（默认 `1_000_000`，`0` 表示不限制）控制；容量超限时先清理过期指纹，再按插入顺序淘汰最旧指纹。

Task 去重由 `TASK_DEDUP_TTL`（默认 `0.0`，关闭）与 `TASK_DEDUP_CAPACITY`（默认 `1_000_000`）控制，指纹为 `route + 规范化 payload`；被过滤的任务计 `task_filtered`。

`SharedMemory*` 通常不必手动构造：`CrawlerEngine` 在 `process` 模式下自行用 `Manager` 对象创建它们，传入自定义实现时需要保持上述方法签名。

## 组件 Protocol

五个 `runtime_checkable` Protocol，只约束最小签名，可用于类型标注和 `isinstance` 检查：

| Protocol | 必需成员 | 声明位置 |
| --- | --- | --- |
| `Downloader` | `fetch(request)`、`close()`、可写 `cookies` | `DOWNLOADER` |
| `DownloaderMiddleware` | `process_request`、`process_response` | `DOWNLOADER_MIDDLEWARES` |
| `SpiderMiddleware` | `process_task`、`process_item` | `SPIDER_MIDDLEWARES` |
| `ItemPipeline` | `process_item` | `ITEM_PIPELINES` |
| `StatsExporter` | `export(stats)` | `STATS_EXPORTERS` |

```python
from pcrawl import DownloaderMiddleware, StatsExporter


def is_exporter(component: object) -> bool:
    return isinstance(component, StatsExporter)  # runtime_checkable 只检查成员是否存在
```

`open` / `close` / `process_exception` / `make` / `from_settings` 等钩子都是可选的，运行时按存在性调用；空类不满足任何 Protocol。

## 观测

### `Stats`

`inc(key, value=1)` / `set(key, value)` / `get(key, default=0)` / `snapshot()` / `merge(values)`。

计数器清单见 [信号与统计](../guides/observability.md)。

### `SignalManager`

`connect(signal, handler)` / `disconnect(signal, handler)` / `send(signal, **kwargs)`。处理器语法必须与蜘蛛一致（`Spider` 用 `async def`，`SyncSpider` 用 `def`），交叉使用会抛 `SyntaxMismatch`；其他异常只记日志、不影响采集。信号常量与触发时机见下表，计数器语义见 [信号与统计](../guides/observability.md)。

| 信号常量 | 触发时机 | `send` 关键字参数 |
| --- | --- | --- |
| `SPIDER_OPENED` | `open_spider` 之后、worker 启动之前 | `spider` |
| `SPIDER_CLOSED` | 全部 worker 结束、队列与 purser 关闭之后 | `spider`、`stats` |
| `WORKER_STARTED` | worker 的中间件与 Pipeline 打开之后 | `worker_id`、`spider` |
| `WORKER_STOPPED` | worker 运行结束时（已 `nack` 在途条目、关闭组件） | `worker_id`、`spider` |
| `SESSION_OPENED` | `open_session` 成功返回后 | `worker_id`、`session` |
| `SESSION_CLOSED` | `close_session` 执行完、租约归还后 | `worker_id`、`session` |
| `TASK_RECEIVED` | worker 领取到 task，`start_requests` 之前 | `task`、`worker_id` |
| `TASK_SUCCEEDED` | task 的 `start_requests` 正常返回并 `ack` 后 | `task`、`worker_id` |
| `TASK_FAILED` | 每次 task 失败尝试，`on_task_error` 之后、重试/丢弃判定 | `task`、`exception`、`worker_id` |
| `TASK_DROPPED` | task 重试耗尽被丢弃，`on_task_dropped` 之后 | `task`、`exception`、`worker_id` |
| `REQUEST_RECEIVED` | worker 领取到 request，下载之前 | `request`、`worker_id` |
| `REQUEST_SUCCEEDED` | 下载与回调都成功并 `ack` 后 | `request`、`worker_id` |
| `REQUEST_FAILED` | 每次请求失败尝试：下载异常、命中重试状态码，或回调抛异常 | `request`、`exception`、`response`、`worker_id` |
| `REQUEST_DROPPED` | 请求重试耗尽被丢弃，或回调异常导致结果被丢弃 | `request`、`failure`、`worker_id` |
| `ITEM_SCRAPED` | Item 依次通过 Spider 中间件与全部 Pipeline 之后 | `item`、`worker_id` |

- `*_FAILED` 在每次失败尝试时触发（包括之后会重试的失败），终态用 `*_DROPPED` 与 `*_retried` / `*_dropped` 计数区分；
- `REQUEST_FAILED` 的 `response` 只在有响应时非 `None`；`REQUEST_DROPPED` 的 `failure` 是 `RequestFailure`。

**各模式的可见性**：`inline` 的多个 worker 与 `thread` 的所有 worker 共用引擎的 `SignalManager`，父进程里 `connect` 的处理器都能收到事件。`process` 模式下每个子进程自建 `SignalManager`，`WORKER_*`、`SESSION_*`、`TASK_*`、`REQUEST_*`、`ITEM_SCRAPED` 只在子进程内触发——需要在父进程观测时，用 `StatsExporter` 或让子进程自己转发；父进程只负责 `SPIDER_OPENED` / `SPIDER_CLOSED`。

### `StatsExporter`

`STATS_EXPORTERS` 接受与 `ITEM_PIPELINES` 相同的声明形式（类路径字符串、类或实例），每个条目必须提供 `export(stats)`：

```python
from pcrawl import Settings


class JsonlStatsExporter:
    @classmethod
    def from_settings(cls, settings):
        return cls(settings.get("stats_path", "stats.jsonl"))

    def __init__(self, path: str) -> None:
        self.path = path

    async def export(self, stats):
        """stats 是 Stats.snapshot() 的全量字典；异步 Spider 写成 async def，SyncSpider 写成 def。"""
        with open(self.path, "w", encoding="utf-8") as handle:
            handle.write(repr(stats))


settings = Settings(
    stats_interval=30.0,
    stats_exporters=["myproject.exporters.JsonlStatsExporter"],
)
```

- `STATS_INTERVAL`（默认 `10.0` 秒）控制采样与导出周期，`<= 0` 关闭周期任务；`LOG_ENABLED` 打开时每个周期还会用 `log_stats` 输出一行 INFO 汇总；
- 每次采样前会读取 purser 池指标，写入 `pool.<name>.total` / `open` / `active_leases` / `waiting` / `avg_health` 与 `pool.<name>.counts.<state>`；
- `export` 抛出的异常只记日志，不中断采集；运行结束、关闭队列之前还会执行一次最终导出。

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

## 命令行入口

### `pcrawl.cmdline.execute(argv=None)`

从 Python 调用完整 CLI（项目定位、参数解析、`-a` 传参、退出码均与 `pcrawl` 命令一致），对应 Scrapy 的 `scrapy.cmdline.execute`：

```python
from pcrawl.cmdline import execute

execute(["pcrawl", "crawl", "example", "-a", "region=sh", "--json"])
```

`argv` 包含程序名，省略时读取 `sys.argv`；结束时抛出 `SystemExit(code)`。CLI 的 `-a NAME=VALUE` 与 `CrawlerEngine(spider_args=...)` 是同一机制。

## 错误

`PcrawlError` 及其子类（含 `WorkerError`）、重试与丢弃规则见 [错误处理](errors.md)。
