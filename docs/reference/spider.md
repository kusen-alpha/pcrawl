# Spider 钩子

蜘蛛通过基类声明一种语法，所有钩子必须与之一致：

| 基类 | `syntax` | 合法钩子形态 |
| --- | --- | --- |
| `Spider` | `async` | `async def` 或异步生成器 |
| `SyncSpider` | `sync` | 普通 `def` 或生成器函数 |

```python
from pcrawl import Item, Spider


class DetailSpider(Spider):
    name = "detail"

    async def parse(self, response, ctx=None):
        yield Item(url=response.url)
```

```python
from pcrawl import Item, SyncSpider


class DetailSpider(SyncSpider):
    name = "detail"

    def parse(self, response, ctx=None):
        yield Item(url=response.url)
```

执行模式（`inline` / `thread` / `process`）不是类属性，而是 `CrawlerEngine(..., mode=...)` 的参数；同一蜘蛛可以切换任意模式。

## 类属性

| 属性 | 默认 | 说明 |
| --- | --- | --- |
| `syntax` | `async` / `sync` | 由基类固定，不要手改 |
| `name` | 类名 | 发现注册名（`pcrawl crawl <name>`）、worker id 与 logger 后缀；发现只认类级 `name` |
| `start_urls` | `()` | 基础 `start_tasks` 使用的 URL 元组 |
| `settings` | — | 旧接口；定义该属性会在构造引擎时报 `ConfigError`，请改用 `custom_settings` |
| `custom_settings` | `{}` | Scrapy 风格的 per-spider 覆盖 |

`logger` 是带 `spider` 字段的 `logging.LoggerAdapter`，logger 名为 `pcrawl.spider.<name>`：

```python
self.logger.info("handling %s", response.url)
```

## 构造参数

`Spider.__init__(**spider_args)` 把参数写入实例属性，与 Scrapy 的 spider arguments 相同；库方式启动时由 `CrawlerEngine(spider_args={...})` 传入：

```python
class ListSpider(Spider):
    name = "list"

    def __init__(self, region: str = "cn", **kwargs):
        super().__init__(**kwargs)
        self.region = region

engine = CrawlerEngine(
    ListSpider, {"workers": 4}, mode="thread", spider_args={"region": "sh"}
)
```

- 参数只作用于本次运行：覆盖类属性（例如 `start_urls`）而不修改类本身；
- `thread` / `process` 模式下每个 worker 用同一份参数新建自己的 Spider 实例；
- `process` 模式的参数随 worker 启动配置跨进程传递，需要可 pickle；
- 传入 Spider 实例时不能再给 `spider_args`，引擎会报 `ConfigError`。

CLI 用 `-a NAME=VALUE` 传同样的参数（值按 `-s` 的字面量规则解析）；脚本里也可以调用 `pcrawl.cmdline.execute` 走完整 CLI。

## 钩子总览

| 钩子 | 调用位置 | 时机 |
| --- | --- | --- |
| `start_resources(*, mode)` | 父实例 | worker 启动前，构造并返回 purser |
| `open_spider()` | 父实例 | 资源就绪后、`start_tasks` 前，一次 |
| `start_tasks(ctx=None)` | 父进程 seed 上下文 | 后台流式生产 `Task` |
| `start_requests(task, ctx=None)` | 执行 worker | 每个 task 领取后 |
| `parse(response, ctx=None, **cb_kwargs)` | 执行 worker | 每个成功响应 |
| `open_session(ctx)` | 执行 worker | 每个会话开始，租约在此获取 |
| `session_routes(ctx)` | 执行 worker | `open_session` 成功之后、首次 claim 之前 |
| `close_session(ctx, reason)` | 执行 worker | 每个会话结束，框架归还租约之前 |
| `on_task_error(task, exc, ctx)` | 执行 worker | 每次 task 失败、重试或丢弃判定之前 |
| `on_task_dropped(task, exc, ctx)` | 执行 worker | task 重试耗尽被丢弃时 |
| `on_request_dropped(request, failure, ctx)` | 执行 worker | 请求重试耗尽被丢弃，或回调异常导致结果被丢弃 |
| `close_spider(reason)` | 父实例 | 全部 worker 结束后、队列与 purser 关闭前 |

零参数 `start_requests()` 种子形态已删除：所有初始工作都经 `start_tasks`。表中之外的旧接口也已删除：`Spider.resources`、`Spider.settings` 一旦定义就会在构造引擎时报 `ConfigError`。

## 生命周期

```mermaid
sequenceDiagram
    participant E as Engine
    participant S as Spider
    E->>S: start_resources(*, mode)
    E->>S: open_spider()
    Note over E,S: 启动队列、purser 与 worker
    loop seed（父进程）
        E->>S: start_tasks(ctx)
    end
    loop 每个 worker 会话
        E->>S: open_session(ctx)
        E->>S: session_routes(ctx)
        E->>S: start_requests(task, ctx)
        E->>S: parse(response[, ctx], **cb_kwargs)
        Note over E,S: 失败路径：on_task_error → 重试；重试耗尽时 on_task_dropped / on_request_dropped
        E->>S: close_session(ctx, reason)
    end
    E->>S: close_spider(reason)
```

## 方法与调用时机

### `start_resources(*, mode)`

启动阶段调用一次，返回值必须匹配当前 (语法, 模式)：

| 语法 | `inline` | `thread` | `process` |
| --- | --- | --- | --- |
| `Spider` | `Purser` | `ThreadPurser` | `ProcessPurser` |
| `SyncSpider` | `SyncPurser` | `SyncThreadPurser` | `SyncProcessPurser` |

```python
import purser

async def start_resources(self, *, mode):
    if mode == "inline":
        ps = purser.Purser()
    elif mode == "thread":
        ps = purser.ThreadPurser()
    else:
        ps = purser.ProcessPurser()
    pool = await ps.create_pool("account", "account", acquire_mode="lease", max_slots=1)
    await pool.upsert(records, import_validate="on_import")
    return ps
```

- 门面类型不符会抛 `ConfigError`（例如 `inline` 模式返回 `ThreadPurser`）；
- 不实现该钩子或返回 `None` 时不启动任何 purser；
- 运行结束后引擎关闭门面；
- 不支持旧的 `Spider.resources` 类变量；
- 在 `open_spider` 之前、worker 启动之前执行。

详见 [资源会话](../guides/resources.md)。

### `open_spider()`

worker 启动前调用一次，所有模式都只在父实例执行。`thread` / `process` 的每个 worker 另有独立 Spider 实例，worker 初始化应放在 `open_session`。

### `start_tasks(ctx=None)`

产出入队 `Task`。基础实现把每个 `start_urls` 变成 `Task(payload={"url": ...})`。

```python
async def start_tasks(self, ctx=None):
    for row in await load_rows():
        yield Task(payload=row)
```

- 只允许 `Task`；产出 `Request` / `Item` 会抛 `TypeError`；
- 该钩子在父进程的 seed 上下文执行，此时没有 worker 会话（`ctx.session` 为 `None`）；需要会话请使用 `start_requests(task, ctx)`；
- 引擎在后台流式消费：产出即入队，`task_seed_high_watermark > 0` 时队列达到高水位暂停生产（`0` 关闭背压）；
- 抛出的异常会中断运行并以 `close_reason="error"` 上抛。

### `start_requests(task, ctx=None)`

把 task 转成零个或多个结果，在执行 worker 上运行。每个 task 的结果可以包含 `Request`、`Item`、`Mapping` 或 `Task`：

```python
async def start_requests(self, task, ctx=None):
    if task.payload.get("direct"):
        yield Item(source="inline", **task.payload)
        return
    yield Request(task.payload["url"], callback=self.parse)
```

基础实现要求 `task.payload["url"]`；自定义 payload 时覆写该方法。产出的绑定方法回调会在被 claim 时重绑定到执行 worker。

### `parse(response, ctx=None, **cb_kwargs)`

默认回调。可 yield `Request`、`Item`、`Mapping`、`Task`：

```python
async def parse(self, response, ctx=None):
    yield Item(url=response.url, status=response.status)
```

回调签名支持 `callback(response, **cb_kwargs)` 与 `callback(response, ctx, **cb_kwargs)`；带 `ctx` 时会自动注入。

### `open_session(ctx)` / `close_session(ctx, reason)`

每个 worker 会话开始/结束时调用。资源就是这个会话自己用 purser 原生 API 获取的租约：

```python
async def open_session(self, ctx):
    pool = await ctx.purser.get_pool("account")
    lease = await pool.acquire(AcquireRequest(use_limit=10))
    ctx.session.leases["account"] = lease
    ctx.session.user["client"] = Client(lease.payload)

async def close_session(self, ctx, reason):
    ctx.session.user["client"].close()
```

- 会话租约由 Spider 自己 `acquire` 并存进 `ctx.session.leases`；`close_session` 之后框架会对仍持有的租约调用 `release`；
- 异步门面用 `await ctx.purser.get_pool(name)`，阻塞门面用 `ctx.purser.pool(name)`；
- purser 的 `PoolEmpty` / `PoolExhausted` / `QuotaExceeded` / `NoSuitableResource` 会让 worker 等待后重试打开会话，最多 `resource_retries` 次；
- purser 的 `LeaseLost` / `LeaseExpired` / `LeaseRevoked` 会让 worker 回收会话并在新条目上重试；
- 资源不可用但不想抛异常时，调用 `await ctx.invalidate(outcome)`（`SyncSpider` 中直接 `ctx.invalidate(outcome)`）：当前 task/request 收尾后回收会话；
- `close_session` 抛异常只记日志，租约仍会释放；
- 每个会话持有自己的 CookieJar（`ctx.session.cookies`）：下载器自动在请求上应用它，并把响应的 `Set-Cookie` 写入其中；`Response.cookies` 只是当前响应的原始 `Set-Cookie` 头元组，需要累积状态时读 `ctx.session.cookies`；
- `close_session` 之后会话 cookie 一并丢弃，跨会话续用需要 Spider 自己持久化；
- `thread` / `process` 模式下每个 worker 的 Spider 实例各调用一次。

### `session_routes(ctx)`

会话级路由过滤器：决定这个 worker 会话能从哪些 route 上领取 Task 和 Request。

```python
async def session_routes(self, ctx) -> set[str] | None:
    account = ctx.user["account"]
    return {account["id"]}
```

**调用时机**

- 每个 worker 会话在 `open_session` 成功之后、第一次 claim 之前调用一次，因此可以直接用 `open_session` 写进 `ctx.session.user` 的状态（账号、浏览器、代理等）计算路由。
- 会话因空闲超时、`invalidate` 或租约丢失结束并重建时，新会话会重新调用一次，路由可以随新租到的账号变化。
- 必须与蜘蛛语法一致：`Spider` 的组件写 `async def`，`SyncSpider` 的组件写 `def`；双向交叉都会抛 `SyntaxMismatch`，该异常永远致命。
- 只影响 worker 的 claim，不影响 seed 阶段产出初始 Task/Request。

**返回值语义**

| 返回 | 含义 |
| --- | --- |
| `None` | 不限路由，所有 Task/Request 都可领取 |
| `set()` | **同样是不限**；实现按假值处理，空集合不等于“什么都不领” |
| `{"a", "b"}` | 只领取 `route` 恰好为 `a` 或 `b` 的条目 |
| 其他可迭代对象 | 按 `route in 返回值` 判断；建议始终返回 `set[str]`，不要返回字符串（`"abc"` 会退化成子串匹配） |

匹配是字符串精确相等（区分大小写），TaskQueue 与 RequestQueue 使用同一规则：

- `Task.route` 与 `Request.route` 默认都是 `""`；
- 受限会话不会领取 `route=""` 的条目；
- 重试、`nack` 重新入队不改变 route，条目仍按原来的 route 参与匹配。

**两个常见坑**

1. `start_requests(task, ctx)` 里直接 `yield Request(...)` **不会**继承 `task.route`，新请求的 route 仍是 `""`。给路由任务产请求时要显式写 `Request(url, route=task.route)`；只有 `Response.follow()` 会自动沿用当前请求的 route。
2. 如果所有会话都返回受限集合，任何集合都不包含的 route（包括 `""`）会永远无人领取：`keep_alive=False` 时 worker 也只会反复重建会话空转等待。要么保证每个可能出现的 route 都有会话覆盖，要么保留一个返回 `None` 的兜底会话。

**示例：按账号亲和**

```python
class AccountSpider(Spider):
    name = "account"

    async def start_tasks(self):
        for account in ACCOUNTS:
            yield Task(route=account["id"], payload={"url": "https://example.com/list"})

    async def open_session(self, ctx):
        pool = await ctx.purser.get_pool("account")
        lease = await pool.acquire()
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def session_routes(self, ctx):
        return {ctx.user["account"]["id"]}   # 只领取本会话所租账号的任务

    async def start_requests(self, task, ctx):
        yield Request(task.payload["url"], route=task.route)  # 请求必须带上同一 route

    async def parse(self, response, ctx=None):
        yield response.follow("/next", callback=self.parse)   # follow 自动继承 route
```

运行在 `thread` 模式：`CrawlerEngine(AccountSpider, {"workers": 2}, mode="thread")`。

“一个会话 = 一个账号/浏览器”的登录类场景就靠这个钩子保证任务落到持有对应账号的会话上。路由匹配完全发生在 worker 的 claim 侧，队列本身不按 route 分桶：内存队列与共享内存队列语义一致。更多调度视角见 [队列与持久化](../guides/queues.md#routes)。

### `on_task_error(task, exc, ctx)`

每次 task 失败、在重试或丢弃判定之前调用。`task.retries` 已累加，`on_task_dropped` 是否会被调用还未确定。适合记录失败原因；自身异常只记日志，不影响后续判定。

### `on_task_dropped(task, exc, ctx)`

task 重试次数耗尽（`task.retries > max_retries`）被丢弃时调用一次。触发顺序是：

1. `on_task_error` → `TASK_FAILED` 信号 → 判定重试或丢弃；
2. 重试时计 `task_retried` 并 `nack`（带 `task_retry_delay` 延迟）；
3. 丢弃时计 `task_dropped`、`ack`，再调用 `on_task_dropped` 并发送 `TASK_DROPPED` 信号。

```python
async def on_task_dropped(self, task, exc, ctx):
    self.logger.error("task %s dropped: %r", task.id, exc)
    dead_letter.append({"task": task.to_dict(), "error": repr(exc)})
```

只有重试耗尽才算丢弃：`IgnoreRequest`、`CloseSpider` 与租约丢失引发的重投都不会调用该钩子，钩子自身异常只记日志。

### `on_request_dropped(request, failure, ctx)`

请求被丢弃时调用一次，`failure` 是 `RequestFailure(request, exception, response, retries)`。两种触发场景：

| 场景 | 前置计数 | `failure` 内容 |
| --- | --- | --- |
| 下载异常 / 命中重试状态码，且重试次数耗尽、无 `errback` | `request_dropped` | `exception` 或 `response` 二者之一 |
| 回调抛异常且 `callback_exceptions_fatal=False`，本次结果被丢弃 | `request_failed` + `request_dropped` | `exception` 与触发它的 `response` |

```python
async def on_request_dropped(self, request, failure, ctx):
    self.logger.warning("dropped %s: %s", request.url, failure.exception)
    dead_urls.add(request.url)
```

以下情况不会调用该钩子：`request_retried` 的重试、`IgnoreRequest` / `CloseSpider` 的主动跳过、`errback` 已接管失败、robots.txt 禁止（仅 `ack` 并计 `request_robotstxt_forbidden`）。

### `close_spider(reason)`

worker 全部结束后在父实例调用一次。`reason` 取值：

| 值 | 含义 |
| --- | --- |
| `finished` | 正常完成 |
| `error` | 运行抛出未捕获异常 |
| `shutdown` | 主线程收到 `SIGINT` / `SIGTERM` / `SIGBREAK` 后优雅停止 |
| `CloseSpider.reason` | 主动关闭时传入的原因（默认 `cancelled`） |

## 上下文对象

### `SpiderContext` / `SyncSpiderContext`

回调、会话钩子、`start_tasks`、`on_task_error`、`on_task_dropped`、`on_request_dropped` 都会收到 `ctx`（seed 阶段同样有，只是没有会话）：

| 字段/方法 | 说明 |
| --- | --- |
| `spider` / `settings` / `session` | 当前实例、配置、会话（seed 阶段为 `None`） |
| `purser` | `start_resources` 返回的 purser 门面（异步或阻塞，与语法一致） |
| `stats` / `signals` | 当前 worker 的统计与信号 |
| `worker_id` | worker 标识 |
| `runtime` / `downloader` | 内部运行时与下载器 |
| `invalidate(outcome)` | 标记会话不可用；当前条目结束后回收会话。`SpiderContext` 上需要 `await` |
| `ctx.user` | `session.user` 的快捷方式；无会话时访问会报 `ConfigError` |

两个上下文除 `invalidate` 外字段完全一致；`SyncSpiderContext` 用的是阻塞门面，`SpiderContext` 用的是异步门面。

### `WorkerSession`

| 字段/方法 | 说明 |
| --- | --- |
| `id` / `worker_id` | 会话与 worker 标识 |
| `leases` | 池名 → purser 租约（`Lease` / `RemoteLease` / 阻塞句柄） |
| `user` | worker 本地可变状态 |
| `cookies` | 会话级 `CookieJar`，由下载器自动应用与更新；会话结束即丢弃 |
| `release_all(...)` | 释放全部租约；由运行时在会话收尾时调用，单个失败只记日志 |
| `invalidate(outcome)` | 标记会话不可用；当前条目收尾后回收会话（不抛异常） |
| `invalidated` / `outcome` | 已调用 `invalidate` 及其 outcome |
