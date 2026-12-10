# pcrawl

一个受 Scrapy 组件模型启发、原生支持 purser 资源租约的通用采集运行时。

pcrawl 只提供**框架能力**：执行模式、任务/请求队列、下载器、中间件、Pipeline、信号、统计和资源租约托管。浏览器对象、账号对象、代理客户端等具体资源怎么创建和使用，全部由 `Spider` 子类决定。

## 核心模型

```
start_urls ──> 基类 start_tasks ──> TaskQueue ──┐
                                                 ├─ round-robin claim ──> WorkerRuntime
重写 start_requests() ───────────> RequestQueue ─┘
                                                 │
                                                 ├─ WorkerSession（purser 租约 + session.user）
                                                 └─ Request（download → callback → 结果处理）
```

* `Task`：可序列化的业务单位，只保存 `payload`、`route`、`priority` 等业务字段，不含 HTTP 字段。
* `Request` / `Response`：独立调度、独立重试的 HTTP 单位，命名和用法与 Scrapy 对齐。
* `TaskQueue` / `RequestQueue`：两类队列各自消费；worker 在两者之间轮转，任务与请求互不阻塞。
* `start_urls` 默认走完整链路：基类 `start_tasks` 生成 `Task`，基类 `start_requests` 再生成 `Request`。只有重写 `start_tasks` / `start_requests` 时，对应阶段才走子类逻辑。
* `start_resources(*, mode)`：接收执行模式，返回 `EmbeddedPurser` / `ProcessPurser` / `SyncProcessPurser` / `None`；引擎按 `purser_mode` 校验并负责启动与关闭，pcrawl 不包装 purser。
* `ctx.purser`：`inline` / `async` 就是返回的 purser 实例；`thread` / `process` 是官方 `worker(address)` 句柄（父对象是 `ProcessPurser` 用 `ProcessPurser.worker`，是 `SyncProcessPurser` 用 `SyncProcessPurser.worker`）；`ctx.purser.pool(name)` 与单独使用 purser 相同。
* `WorkerSession`：`ctx.session.leases` 按池名存放本会话租约，`ctx.session.user` 存浏览器/账号等本地对象；会话结束框架自动归还租约。

## 安装

要求 Python 3.10+。

```bash
# purser 与本项目同级时
pip install -e ../purser
pip install -e .[dev]
```

没有 purser 也可以运行普通 HTTP 采集；不实现 `start_resources` 或让它返回 `None` 时不会启动任何 purser。

## 快速开始

```bash
pcrawl startproject myproject
cd myproject
pcrawl genspider example example.com
pcrawl list
pcrawl crawl example --json
```

命令与 Scrapy 对齐，共五个：

| 命令 | 用途 | 需要项目 |
| --- | --- | --- |
| `pcrawl startproject NAME [DIR]` | 生成 `pcrawl.cfg`、项目包和 `spiders/` | 否 |
| `pcrawl genspider NAME DOMAIN [--force]` | 在 `NEWSPIDER_MODULE` 下生成 spider | 是 |
| `pcrawl crawl NAME [options]` | 按注册名运行 spider | 是 |
| `pcrawl list` | 列出已注册 spider | 是 |
| `pcrawl settings [--get NAME] [--spider NAME]` | 查看合并后的配置 | 是 |

项目定位顺序为 `--settings-module` → `PCRAWL_SETTINGS_MODULE` → 从当前目录向上查找 `pcrawl.cfg`；找到项目根后会自动加入 `sys.path`，因此在项目子目录里也能运行。完整参数见 [CLI 文档](docs/reference/cli.md)。

## 配置

`Settings` 保留框架的已知字段，同时兼容 Scrapy 风格的动态配置键和访问方法：

```python
from pcrawl import Settings

settings = Settings(
    DOWNLOAD_TIMEOUT=10,                    # Scrapy 风格名称 -> download_timeout
    CUSTOM_EXTENSION_KEY={"enabled": True}, # 任意扩展键
)

settings.getint("CONCURRENT_REQUESTS")     # 1
settings.getbool("KEEP_ALIVE")             # False
settings.getlist("SPIDER_MIDDLEWARES")     # []
settings.getlist("SPIDER_MODULES")         # []
settings.getdict("CUSTOM_EXTENSION_KEY")   # {"enabled": True}
settings.get("CUSTOM_EXTENSION_KEY")       # {"enabled": True}
settings["CUSTOM_EXTENSION_KEY"]           # {"enabled": True}
```

常用 Scrapy 名称映射：

| Scrapy 风格 | pcrawl 字段 |
| --- | --- |
| `QUEUE_ORDER` | `queue_order` |
| `CONCURRENT_REQUESTS` / `CONCURRENCY` | `workers` |
| `RETRY_TIMES` / `MAX_RETRIES` | `request_max_retries` |
| `RETRY_DELAY` | `request_retry_delay` |
| `RETRY_HTTP_CODES` | `request_retry_http_codes` |
| `RETRY_PRIORITY_ADJUST` | `request_retry_priority_adjust` |
| `RETRY_MAX_DELAY` | `request_retry_max_delay` |
| `TASK_MAX_RETRIES` | `task_max_retries` |
| `TASK_RETRY_DELAY` | `task_retry_delay` |
| `REQUEST_DEDUP_TTL` | `request_dedup_ttl` |
| `INFLIGHT_TIMEOUT` | `inflight_timeout` |
| `WORKER_RESTART_LIMIT` | `worker_restart_limit` |
| `ROBOTSTXT_OBEY` / `ROBOTSTXT_CACHE_TTL` | `robotstxt_obey` / `robotstxt_cache_ttl` |
| `STATS_INTERVAL` / `STATS_EXPORTERS` | `stats_interval` / `stats_exporters` |
| `DOWNLOAD_TIMEOUT` | `download_timeout` |
| `USER_AGENT` | `user_agent` |
| `DOWNLOADER_MIDDLEWARES` | `downloader_middlewares` |
| `DOWNLOADER` | `downloader` |
| `SPIDER_MIDDLEWARES` | `spider_middlewares` |
| `SPIDER_MODULES` | `spider_modules` |
| `ITEM_PIPELINES` | `item_pipelines` |
| `LOG_LEVEL` | `log_level` |
| `LOG_FILE` / `LOG_ENABLED` / `LOG_FORMAT` | `log_file` / `log_enabled` / `log_format` |
| `NEWSPIDER_MODULE` | `newspider_module` |

项目级配置可以放在 settings 模块中，模块内只有全大写名称会被读取：

```python
# myproject/settings.py
WORKERS = 16
DOWNLOAD_TIMEOUT = 15
DOWNLOADER_MIDDLEWARES = {
    "myproject.middleware:ProxyMiddleware": 500,
}
CUSTOM_EXTENSION_KEY = "project-level"
```

通过 `PCRAWL_SETTINGS_MODULE=myproject.settings` 或 `pcrawl.cfg` 指定：

```ini
# pcrawl.cfg
[settings]
default = myproject.settings
```

Spider 可以用 `custom_settings` 做局部覆盖：

```python
class MySpider(Spider):
    custom_settings = {
        "WORKERS": 4,
        "ITEM_PIPELINES": {"myproject.pipelines:Store": 300},
    }
```

配置优先级从低到高为：

1. `Settings` 默认值；
2. 项目 settings 模块（`PCRAWL_SETTINGS_MODULE` / `pcrawl.cfg`）；
3. `Spider.custom_settings`；
4. `CrawlerEngine(..., settings)` 与 CLI `-s` 覆盖。

执行模式不在这套配置里：它由 `Spider` 子类的 `execution_mode` 决定，`Settings` 和 CLI 都不能覆盖。

```bash
pcrawl crawl my-spider \
  --settings-module myproject.settings \
  -s WORKERS=8 \
  -s DOWNLOAD_TIMEOUT=15
```

`-s/--set` 的值会先按 Python 字面量解析，因此可以直接写数字、列表和字典；字符串不需要额外引号。

## 日志

日志由 `configure_logging(settings)` 按 `LOG_*` 配置安装 handler；CLI 的 `crawl` 会自动调用。以库方式运行时，在 `engine.run()` 前调用一次即可：

```python
from pcrawl import CrawlerEngine, configure_logging

engine = CrawlerEngine(MySpider)
configure_logging(engine.settings)
stats = engine.run()
```

| 设置 | 默认 | 说明 |
| --- | --- | --- |
| `LOG_ENABLED` | `True` | `False` 时安装 `NullHandler`，等效 `--nolog` |
| `LOG_FILE` | `None` | 设置后写入文件，否则写 stderr |
| `LOG_FILE_APPEND` | `True` | `False` 时每次运行截断 |
| `LOG_FORMAT` | `%(asctime)s [%(name)s] %(levelname)s: %(message)s` | 可引用 `%(spider)s` |
| `LOG_DATEFORMAT` | `%Y-%m-%d %H:%M:%S` | |
| `LOG_ENCODING` | `utf-8` | 文件编码 |
| `LOG_LEVEL` | `INFO` | 根 handler 级别；`Crawled` 是 DEBUG |
| `LOG_LEVELS` | `{}` | 覆盖第三方 logger，如 `{"httpx": "DEBUG"}` |
| `LOG_SHORT_NAMES` | `False` | `pcrawl.engine` 显示为 `pcrawl` |
| `LOG_STDOUT` | `False` | 把 `print` 输出重定向到日志 |
| `LOG_INSTALL_ROOT_HANDLER` | `True` | 是否安装 root handler |
| `LOG_FORMATTER` | `pcrawl.logformatter:LogFormatter` | 请求 crawled/dropped 日志格式 |
| `STATS_INTERVAL` | `10.0` | 统计采样周期（秒）；`0` 关闭周期采样，结束时仍会导出一次 |
| `STATS_EXPORTERS` | `()` | 统计导出器（组件路径或实例），需实现 `export(stats)` |

```bash
pcrawl crawl example --loglevel DEBUG --logfile run.log
pcrawl crawl example -s LOG_FORMAT='%(asctime)s [%(spider)s] %(message)s'
```

`Spider.logger` 是带 `spider` 字段的 `logging.LoggerAdapter`；`%(spider)s` 在非 spider 记录中显示为 `-`。请求成功记 DEBUG `Crawled (<status>) <url>`，最终丢弃记 WARNING `Dropped <url>: <reason>`。日志记录同时计入 `log_count/<LEVEL>` 统计。

`STATS_INTERVAL > 0` 时引擎按周期采样统计，并补充各资源池的 `pool.<name>.*` 指标（`total`、`active_leases`、`waiting`、`counts.<state>` 等）；`STATS_EXPORTERS` 中的导出器在每次采样和结束时收到同一份统计快照。

## Spider 发现

CLI 按 spider 的注册名启动，名字来自 `SPIDER_MODULES` 中扫描到的类属性 `name`：

```python title="myproject/settings.py"
SPIDER_MODULES = ["myproject.spiders"]
```

```bash
pcrawl list --settings-module myproject.settings
pcrawl crawl my-spider --settings-module myproject.settings
```

`SPIDER_MODULES` 会递归导入包内子模块，只注册定义在该模块中、且类属性 `name` 非空的 `Spider` 子类；重名时后加载的类生效并发出 `UserWarning`。未知名字会抛出 `KeyError: Spider not found: <name>`。发现只读取项目 Settings，不读取 `Spider.custom_settings`。

## Spider 执行模式

执行模式由 Spider 类唯一决定，不通过 `Settings` 或 CLI 配置：

| 类 | 模式 | 说明 |
| --- | --- | --- |
| `Spider` | `inline` | 同步风格，单 event loop；同步回调可用，但阻塞调用会阻塞 worker |
| `AsyncSpider` | `async` | 异步回调与可配置并发 |
| `MultiThreadSpider` | `thread` | 多线程 worker；每个线程创建独立 Spider 实例 |
| `MultiProcessSpider` | `process` | 多进程 worker；每个子进程创建自己的 Spider 实例 |

```python
from pcrawl import AsyncSpider


class MyAsyncSpider(AsyncSpider):
    custom_settings = {
        "WORKERS": 8,
    }
```

要切换执行方式，直接继承对应的 Spider 类，例如把 `AsyncSpider` 换成 `MultiThreadSpider`。默认 `Spider` 就是同步入口，`inline` 模式仍运行在 asyncio 事件循环上。`MultiProcessSpider` 只在本机运行，任务与请求队列由 `multiprocessing.Manager` 的共享内存提供，不依赖外部服务。`start_resources` 会收到当前执行模式：`inline` / `async` 返回 `EmbeddedPurser`，`thread` / `process` 返回 `ProcessPurser` 或 `SyncProcessPurser`；`purser_mode` 只做校验。

## 最小 Spider

```python
from pcrawl import AsyncSpider, Item, Settings


class SimpleSpider(AsyncSpider):
    name = "simple"
    start_urls = ("https://example.com/",)
    custom_settings = Settings(workers=4)

    async def parse(self, response):
        yield Item(
            url=response.url,
            status=response.status,
            title=response.css("title::text").get(),
        )
```

```bash
pcrawl crawl simple-http --settings-module examples.settings --workers 4
```

`start_urls` 默认走两段基类逻辑：基类 `start_tasks` 为每个 URL 生成 `Task(payload={"url": url})` 入任务队列，worker 领取后再由基类 `start_requests` 生成 `Request` 入请求队列。只有重写了这两个方法，才走子类自己的逻辑。回调既可以是同步函数，也可以是 `async def`；声明 `(self, response)` 或 `(self, response, ctx)` 都可以，引擎按签名注入 `ctx`。

`Response` 内置 parsel 选择器，并自动识别页面 `<base href>`：

```python
def parse(self, response):
    yield response.follow(response.css("a.next::attr(href)").get(), callback=self.parse_page)

def parse_page(self, response):
    yield Item(title=response.css("h1::text").get())
    yield from response.follow_all(
        response.css("a.detail::attr(href)").getall(),
        callback=self.parse_detail,
    )

def parse_detail(self, response):
    yield Item(url=response.url)
```

`response.follow(...)` 默认沿用当前请求的 callback、`meta`、`cb_kwargs`、`route` 和 `priority`；`follow_all(...)` 返回请求迭代器。请求的 callback/errback 也可以是字符串方法名或 `module:function` 路径，便于 thread/process 队列重绑定或跨进程序列化。


## Spider 生命周期

`Spider` 提供两级生命周期钩子：

| 钩子 | 调用时机 | 范围 |
| --- | --- | --- |
| `open_spider()` | `start_resources` 完成、`start_tasks` 之前 | 每次运行一次，父进程 |
| `close_spider(reason)` | worker 结束、队列和 purser 关闭之前 | 每次运行一次，父进程 |
| `open_session(ctx)` | 每个 worker 会话开始、第一次 claim 之前 | 每个 worker 会话 |
| `close_session(ctx, reason)` | 会话结束、框架归还租约之前 | 每个 worker 会话 |

`close_spider` 的 `reason` 在正常结束时为 `"finished"`，运行抛出异常时为 `"error"`，接收到 `SIGINT` / `SIGTERM` / `SIGBREAK` 后优雅关闭时为 `"shutdown"`；在回调、`start_requests` 或 Item Pipeline 中抛出 `CloseSpider("reason")` 时为该自定义值。`CloseSpider` 会让所有 worker 优雅停止，当前 task/request 直接丢弃而不重试。两个 Spider 级钩子都支持同步或 `async def` 实现。`thread` / `process` 模式下每个 worker 会创建自己的 Spider 实例，但不会重复执行 `open_spider` / `close_spider`；worker 本地状态请放在 `open_session` / `ctx.session.user`。

```python
class MySpider(AsyncSpider):
    async def open_spider(self):
        self.task_db = await connect_task_db()

    def start_tasks(self):
        yield from self.task_db.iter_open_tasks()

    async def close_spider(self, reason):
        await self.task_db.close()
```

## 任务与请求

pcrawl 把“业务任务”和“HTTP 请求”拆成两层独立队列：

```text
start_urls
   │ 基类 start_tasks：每个 URL -> Task(payload={"url": url})
   ▼
TaskQueue ──claim Task──> start_requests(task, ctx) ──> RequestQueue
                                                          │
                                      claim Request -> 下载 -> callback / errback
```

* `Task`：只承载业务字段（`payload`、`route`、`priority`、重试计数），适合从数据库、文件、API 读取的批量工作。
* `Request`：独立的 HTTP 调度单位，支持 `priority`、`route`、`resources`、`callback`、`errback`、`cb_kwargs`、`dont_filter` 和独立重试。
* 两类队列由 worker 轮转消费：任务积压不会阻塞请求下载，请求积压也不会阻塞任务转换；多个 worker 下两者可以并行推进。

### 生产入口

* `start_urls`：基类 `start_tasks` 为每个 URL 生成 `Task(payload={"url": url})` 入任务队列；基类 `start_requests` 再把它变成 `Request` 入请求队列。
* `start_tasks(ctx)`：重写后替代基类任务来源；只 yield `Task`，yield `Request` 会明确报错。
* `start_requests(task, ctx)`：重写后替代基类请求来源；基类版本读取 `task.payload["url"]`，worker 每领取一个 `Task` 调用一次。不需要 HTTP 时可以继续 `yield Task` 或直接 `yield Item`。
* `start_requests(self)`：零参数重写作为一次性初始请求来源，在 worker 启动前由父进程直接灌入请求队列；只能 yield `Request`。
* `parse(response)`：请求完成后的默认回调。

旧版 `handle_task` 已移除，任务处理统一走 `start_requests(task, ctx)`。

基类 `start_tasks` + `start_requests` 已经覆盖 `start_urls` 的完整链路：重写 `start_tasks` 时请确保 `start_requests` 能处理你的 `Task.payload`；重写 `start_requests` 时则由你的方法处理基类生成的 `{"url": ...}` payload。零参数 `start_requests` 只用于一次性初始请求，不要与 `start_tasks` 混用。

外部任务源示例：

```python
from pcrawl import AsyncSpider, Item, Request, Task


class ExternalTaskSpider(AsyncSpider):
    def start_tasks(self, ctx=None):
        for row in read_tasks_from_somewhere():
            yield Task(route=row["site"], payload=row)

    async def start_requests(self, task, ctx):
        yield Request(
            url=task.payload["url"],
            callback=self.parse,
            meta={"task_id": task.id},
        )

    async def parse(self, response, ctx):
        yield Item(url=response.url, status=response.status)
        yield response.follow(response.css("a.next::attr(href)").get())
```

### 请求去重、重试与 errback

请求入队时默认按 `METHOD + URL（去掉 fragment）+ body` 指纹去重；`Request(dont_filter=True)` 可绕过。`Settings(request_dedup_ttl=...)` 控制指纹保留时间，`0` 表示整个运行期间都保留。

```python
settings = Settings(
    request_max_retries=3,             # 每个 Request 的最大重试次数
    request_retry_delay=1.0,           # 固定/基础重试间隔（秒）
    request_retry_http_codes=(429, 500, 502, 503, 504),
    request_retry_priority_adjust=-1,  # 重试请求降低优先级
    request_retry_max_delay=60.0,      # Retry-After 的上限
    task_max_retries=2,                # Task 自身重试
)
```

* 网络异常和配置的 HTTP 状态码会触发请求级重试；响应带 `Retry-After` 时优先使用它，并受 `request_retry_max_delay` 限制。
* `Request(max_retries=...)` 可以覆盖单个请求的重试次数。
* 设置 `errback` 后，失败会交给 errback 处理，不再自动重试；errback 收到 `RequestFailure(request, exception, response, retries)`。
* 重试次数耗尽后请求被丢弃并记录 `request_dropped`；去重过滤记录 `request_filtered`。

队列默认按入队顺序 FIFO 消费。`Settings(queue_order="priority")` 会按 `priority` 排序，内存队列与共享内存队列都支持；同优先级内保持入队顺序。`start_tasks` 流式灌入任务，`task_seed_high_watermark`（默认 `1000`）为队列高水位，触顶时暂停生产，`0` 关闭背压。

## 资源会话

资源类型不内置。`start_resources(self, *, mode)` 拿到当前执行模式，构造并返回 `EmbeddedPurser`（`inline` / `async`）或 `ProcessPurser` / `SyncProcessPurser`（`thread` / `process`，同步句柄选 `SyncProcessPurser`），也可以返回 `None` 不启用资源。之后全部是 purser 原生 API：`create_pool()`、`pool(name)`（即 `get_pool` 的别名）、`upsert()`、`acquire()`、`admin.ban()` 等，签名与单独使用 purser 一致。

引擎只做三件事：按 `purser_mode` 校验返回值，启动与关闭 purser，在会话结束时归还 `ctx.session.leases` 中登记的租约。

```python
from pcrawl import AsyncSpider, Item, Settings, Task
from purser import AcquireRequest, EmbeddedPurser, ProcessPurser


class AccountSpider(AsyncSpider):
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
                {"id": "a1", "username": "u1"},
                {"id": "a2", "username": "u2"},
            ],
            import_validate="on_import",
        )
        return ps

    def start_tasks(self):
        yield Task(payload={"query": "x"})

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("account").acquire(
            AcquireRequest(use_limit=10, timeout=30)
        )
        ctx.session.leases["account"] = lease
        ctx.session.user["account"] = lease.payload

    async def start_requests(self, task, ctx):
        # browser = await create_browser(ctx.user["account"])  # 用户代码
        yield Item(query=task.payload["query"], account=ctx.user["account"]["username"])

    def close_session(self, ctx, reason):
        ctx.session.user.clear()
```

`purser_mode` 只控制校验强度：

| 值 | 行为 |
| --- | --- |
| `auto`（默认） | 只校验返回值类型与执行模式兼容 |
| `off` | 禁止 `start_resources` 返回 purser |
| `embedded` | 要求 `EmbeddedPurser`，且执行模式为 `inline` / `async` |
| `local` | 要求 `ProcessPurser` 或 `SyncProcessPurser` |

`thread` / `process` + `purser_mode="embedded"` 在构造引擎时报 `ConfigError`。

会话钩子全部收取 `SpiderContext`：

```python
async def open_session(self, ctx):           # 取租约、建立浏览器/登录态
async def close_session(self, ctx, reason):  # 收尾；reason 说明结束原因
def session_routes(self, ctx):               # 可选：限制该会话能领取的 route
```

`ctx.session.leases` 中的租约在会话结束时由框架归还；手动提前归还用 `await ctx.session.release(name, outcome=...)`。

资源不可用与租约丢失都由 purser 异常驱动：

| 情况 | purser 异常 | 框架动作 |
| --- | --- | --- |
| 暂无可用资源 | `PoolEmpty` / `PoolExhausted` / `QuotaExceeded` / `NoSuitableResource` | 每 0.5 秒重试打开会话，最多 `resource_retries` 次；排队等待由 purser 的 `AcquireRequest(timeout=...)` / `wait_timeout` 完成 |
| 租约丢失 / 过期 / 被撤销 | `LeaseLost` / `LeaseExpired` / `LeaseRevoked` | 回收会话，当前条目重新排队 |
| 资源被封禁 | 由你的代码处理 | 见下方两步写法 |

封禁是两步：`await lease.release(outcome=UsageOutcome.BANNED)` 只记录本次租约结果，`await ctx.purser.pool(name).admin.ban(lease.rid, reason=...)` 才把资源移出可租集合；随后 `ctx.invalidate(UsageOutcome.BANNED)` 让当前会话收尾后重建并换到下一个资源。

`start_resources` 只负责 provisioning，不创建 live 浏览器、账号连接或代理客户端；这些对象应在 `open_session` 取得租约后再创建。

### 自定义 Resource

`upsert()` 既接受普通 dict，也接受 `purser.core.resource.Resource` 子类实例。自定义类型先注册 adapter（传实例），再创建同 `kind` 的池：

```python
from dataclasses import dataclass
from typing import Annotated

from purser import EmbeddedPurser, ProcessPurser
from purser.adapters.base import ResourceAdapter
from purser.core.resource import PayloadField, Resource
from pcrawl import AsyncSpider


@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None
    region: Annotated[str | None, PayloadField()] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


class DeviceSpider(AsyncSpider):
    async def start_resources(self, *, mode):
        ps = EmbeddedPurser() if mode in ("inline", "async") else ProcessPurser()
        ps.register_adapter(DeviceAdapter())
        ps.create_pool("device", "device", acquire_mode="lease", max_slots=1)
        await ps.pool("device").upsert(
            [
                {"id": "device-2", "serial": "SN-2", "region": "us"},
                DeviceResource(
                    id="device-1",
                    kind="device",
                    serial="SN-1",
                    region="cn",
                ),
            ],
            import_validate="on_import",
        )
        return ps

    async def open_session(self, ctx):
        lease = await ctx.purser.pool("device").acquire()
        ctx.session.leases["device"] = lease
        # 四种模式统一从 payload 读取业务字段
        ctx.session.user["device"] = lease.payload
```

`lease.resource` 在四种模式下都会恢复为 adapter 声明的资源类：`inline` / `async` 直接复用原对象；`thread` / `process` 由引擎把 `kind → module:qualname` 传给 worker，再经对应的 `worker(...)` 入口注册类型重建。因此跨线程/进程时资源类必须可从模块路径导入，不要使用局部类、闭包或不可序列化状态的实例；adapter 带构造参数时用 `purser.AdapterSpec.of(...)`。`import_validate="on_import"` 让导入的资源立即可租；否则资源保持 `NEW`，worker 会等待。

浏览器、页面、登录状态、代理客户端都不在框架内。租约续约、`use_limit` 判定与租约过期全部由 purser 负责（默认按 `lease_ttl / 3` 心跳）。

`inline` / `async` 共用一个 `Spider` 实例；`thread` 每个线程、`process` 每个子进程创建独立实例。队列、`Stats`、信号仍然共享。Spider 属性是 worker 本地状态，会话状态放 `ctx.session.user`；不要依赖跨 worker 共享的可变属性。一个 Task 派生出的 Request 不保证回到同一 worker，需要亲和时用 `route`（见 [路由与亲和](docs/guides/queues.md#路由与亲和)）。

## 执行模式

| Spider 类 | mode | 并发单位 | `start_resources` 返回值 |
| --- | --- | --- | --- |
| `Spider` | `inline` | 单事件循环、单任务顺序执行 | `EmbeddedPurser` |
| `AsyncSpider` | `async` | 单事件循环、`workers` 个 runtime 协程 | `EmbeddedPurser` |
| `MultiThreadSpider` | `thread` | `workers` 个 OS 线程，每线程独立事件循环 | `ProcessPurser` / `SyncProcessPurser` |
| `MultiProcessSpider` | `process` | `workers` 个长驻子进程 + supervisor | `ProcessPurser` / `SyncProcessPurser` |

`purser_mode` 默认是 `auto`。显式设置 `purser_mode="embedded"` 时，`thread` / `process` 会直接报错；普通项目不需要设置这个字段。

```python
from purser import ProcessPurser

from pcrawl import MultiProcessSpider, Settings


class MyProcessSpider(MultiProcessSpider):
    custom_settings = Settings(workers=4)

    async def start_resources(self, *, mode):
        ps = ProcessPurser()
        ps.create_pool("account", "account", acquire_mode="lease", max_slots=1)
        return ps
```

进程模式用 `multiprocessing.Manager` 同时共享任务队列和请求队列，只依赖本机共享内存，不需要任何外部消息中间件。pcrawl 面向单主机：需要分布式执行时，请让 `start_tasks` 从外部任务源读取，而不是替换队列后端。

```python
from pcrawl import MultiProcessSpider, Settings


class MyReliableProcessSpider(MultiProcessSpider):
    custom_settings = Settings(workers=8, worker_restart_limit=2)
```

进程 worker 是长驻进程，由 supervisor 统一启动、等待和超时终止：

* **崩溃重启**：worker 异常退出时，supervisor 先按 worker 身份立即回收其未 ack 的领取（claim），再重启该 worker；重启次数受 `worker_restart_limit`（默认 `1`）限制，超过上限抛 `WorkerError`。
* **在途心跳与回收**：存活 worker 按 `INFLIGHT_TIMEOUT / 3` 周期性发送心跳，延长在途条目的回收期限；心跳缺失超过 `INFLIGHT_TIMEOUT`（默认 `300` 秒）的条目会被其他 worker 的例行检查重新入队。
* **优雅关闭**：收到 `SIGINT` / `SIGTERM` / `SIGBREAK` 后停止领取，并对本 worker 在途的条目显式 `nack` 回队列，`close_spider` 的 reason 为 `"shutdown"`。

下载器默认 `trust_env=False`，不会读取系统 `HTTP_PROXY` / `NO_PROXY`。需要环境代理时显式设置 `Settings(trust_env=True)`。

## 组件与钩子

* `open_spider()` / `close_spider(reason)`：整个运行前后各一次，父进程执行；`reason` 为 `finished`、`error`、`shutdown` 或 `CloseSpider` 携带的自定义值。
* `start_urls` / `start_tasks(ctx)`：基类 `start_tasks` 把每个 URL 转成 `Task`；重写后走自定义任务来源，只 yield `Task`。
* `start_requests(task, ctx)`：基类版本把 `task.payload["url"]` 转成 `Request`；重写后可构造任意 `Request` / `Item` / 后续 `Task`。
* `start_requests(self)`：零参数重写，一次性产出初始 `Request`。
* `parse(response[, ctx])`：默认 HTTP 解析入口。
* `open_session(ctx)` / `close_session(ctx, reason)`：用 purser 原生 API 取租约、建立资源对象并在会话结束时收尾。
* `session_routes(ctx)`：返回该会话可领取的 route 集合，会话每次重建都会重新计算；`None`/空集合表示不限，受限会话不领 `route=""` 的条目。详见 [路由与亲和](docs/guides/queues.md#路由与亲和)。
* `start_resources(*, mode)`：按执行模式构造并返回 `EmbeddedPurser` / `ProcessPurser` / `SyncProcessPurser` / `None`，用 purser 原生 API 注册 adapter、创建池、导入记录。
* `on_task_error(task, exc, ctx)`：自定义任务失败处理。
* `on_task_dropped(task, exc, ctx)` / `on_request_dropped(request, failure, ctx)`：条目最终丢弃时的钩子，同时发出 `TASK_DROPPED` / `REQUEST_DROPPED` 信号。

采集期直接用 `ctx.purser.pool(name)` 操作池（与单独使用 purser 相同），用 `ctx.session.leases` / `ctx.session.user` 读写本会话的租约与本地对象。

中间件和 Pipeline 的钩子同时兼容 Scrapy 写法和可选的 `ctx`：

```python
class MyMiddleware:
    def process_request(self, request, spider):            # Scrapy 风格
        ...

class AnotherMiddleware:
    def process_response(self, request, response, spider, ctx):  # 可拿 ctx
        return response
```

| 组件 | 钩子 |
| --- | --- |
| Downloader Middleware | `process_request(request, spider)`, `process_response(request, response, spider)`, `process_exception(request, exc, spider)`, `open()`, `close()` |
| Spider Middleware | `process_task(task, spider)`, `process_item(item, spider)` |
| Pipeline | `process_item(item, spider)`, `open_spider(spider)`, `close_spider(spider)` |

所有钩子都可以额外声明 `ctx` 参数（命名或末位位置参数），引擎会按签名注入。同步和 `async def` 实现都支持。


中间件和 Pipeline：

```python
settings = Settings(
    downloader_middlewares={
        "myproject.middleware:RetryMiddleware": 100,
        "myproject.middleware:ProxyMiddleware": 500,
    },
    spider_middlewares={
        "myproject.middleware:DedupMiddleware": 200,
    },
    item_pipelines={
        "myproject.pipelines:CleanPipeline": 100,
        "myproject.pipelines:StorePipeline": 300,
    },
)
```

组件也接受原来的序列写法，序列中的顺序就是执行顺序。字典写法与 Scrapy 一致：数字越小越先执行；`process_response`、`close` 等反向钩子按相反顺序执行。`thread` / `process` 建议使用类或字符串路径以获得每 worker 独立实例；直接传实例时，thread 模式下实例会被所有 worker 共享，实例和闭包也不保证可跨进程序列化。

## HTTP 行为

* **会话 Cookie**：每个 worker 会话持有独立的 `ctx.session.cookies`（`CookieJar`），下载器自动记录响应 `Set-Cookie` 并在后续请求中回放；匹配按域名，`Path` / `Secure` / `SameSite` 只解析不强制。
* **robots.txt**：`ROBOTSTXT_OBEY=True`（默认关闭）后，worker 通过同一下载器抓取并缓存 `robots.txt`，缓存时长由 `ROBOTSTXT_CACHE_TTL`（默认 `3600` 秒）控制；被规则拒绝的请求计入 `request_robotstxt_forbidden`。
* **按域名限速**：`DOWNLOAD_DELAY`、`RANDOMIZE_DOWNLOAD_DELAY`、`CONCURRENT_REQUESTS_PER_DOMAIN` 与 `AUTOTHROTTLE_*` 由父进程统一协调，四种执行模式共享同一份按域名状态，`thread` / `process` 不会各自放大配额。
* **代理与自定义下载器**：`Request.meta["proxy"]` 按代理值复用独立的 httpx client，可配合租约做逐账号/逐代理轮换；`Settings(downloader=...)` 或 `DOWNLOADER` 可整体替换下载器（实例、类或工厂，类可定义 `from_settings(settings, throttle=...)`），替换对象需实现 `fetch` / `close` 并接受框架写入的 `cookies`。

## 队列

队列实现由执行模式决定，没有独立的队列后端配置：`inline` / `async` / `thread` 使用进程内队列，`process` 使用 `multiprocessing.Manager` 提供的共享内存队列。

| 实现 | 适用模式 | 特性 |
| --- | --- | --- |
| `MemoryTaskQueue` / `MemoryRequestQueue` | inline / async / thread | 线程安全、FIFO/priority；请求队列带去重和延迟重试 |
| `SharedMemoryTaskQueue` / `SharedMemoryRequestQueue` | process | 共享列表、锁与在途表；按 worker 身份记录领取，支持心跳延长与超时回收 |

`queue_order="priority"` 在两种实现上都生效；同优先级内保持入队顺序。共享内存队列把领取记录写入共享的在途表，worker 按 `INFLIGHT_TIMEOUT / 3` 发送心跳延长期限：worker 崩溃时 supervisor 立即按其身份回收，进程意外失联时由 `INFLIGHT_TIMEOUT`（默认 `300` 秒）兜底。

## 文档

开发文档位于 `docs/`，使用 MkDocs Material：

```bash
pip install -e ".[docs]"
mkdocs serve -a 127.0.0.1:8001
# 严格构建
mkdocs build --strict
```

## 目录

```
pcrawl/
  pcrawl/
    engine.py        # 四种模式、LocalScheduler、supervisor
    runtime.py       # worker 主循环、session、请求处理
    spider.py        # Spider 内核、执行模式预设、SpiderContext
    spiderloader.py  # SPIDER_MODULES 扫描与 name 注册表
    settings.py      # 配置分层、Scrapy 风格访问器、项目 settings 模块
    default_settings.py  # 全部配置项的权威默认值
    project.py       # pcrawl.cfg 向上查找、settings 模块解析、sys.path 注入
    commands.py      # startproject / genspider / crawl / list / settings
    cli.py           # argparse 入口
    log.py           # configure_logging、handler、SpiderLoggerAdapter、log_stats
    logformatter.py  # crawled / dropped 日志格式
    templates/       # startproject / genspider 模板
    session.py       # WorkerSession：会话租约与本地状态
    purser_support.py  # purser 返回校验、worker 连接、资源类型还原
    feed.py          # worker 临时文件合并导出
    queue.py         # 任务/请求队列：memory / shared（共享内存）
    throttle.py      # 按域名限速与自适应退避，四种模式共享
    cookies.py       # 会话级 CookieJar
    robots.py        # robots.txt 缓存与判定
    protocols.py     # 中间件与组件协议
    http.py          # Request、Response、RequestFailure
    task.py          # Task
    utils.py         # 回调签名适配、去重指纹、可序列化回调
    downloader.py    # httpx
    middleware.py    # downloader / spider middleware
    pipeline.py
    signals.py
    stats.py
  docs/              # MkDocs 文档站
  examples/
  tests/
```

## 已知边界

* 资源对象不内置；`account`/`proxy`/浏览器都是 Spider 用户代码。
* `purser_mode` 默认 `auto` 只做返回值校验；`thread` / `process` 需要返回 `ProcessPurser` 或 `SyncProcessPurser`（本地调度进程），跨主机调度仍不在 MVP 内。
* 只映射了一部分 Scrapy 配置名；未识别的名称只会作为扩展键保存，可用 `get()` 读取，不会改变运行时。
* `thread` / `process` 模式下信号处理器和 Spider 实例在每个 worker 内独立；Spider 级 `open_spider` / `close_spider` 只在父实例执行一次，主进程只汇总统计。
* 请求去重只对入队请求生效；已经出队、正在处理的请求不会因重复入队被撤回。默认指纹不包含 headers，需要按会话/代理区分时请设置 `dont_filter=True` 并自行去重。
* `start_tasks` 流式生产：产出即入队，`task_seed_high_watermark > 0` 时达到高水位暂停生产，`0` 关闭背压。
* `Retry-After` 只解析秒数形式，不支持 HTTP-date。
* 跨主机分发与 purser serve 不在当前范围内：pcrawl 是单主机运行时，需要横向扩展时请在 `start_tasks` 中对接外部任务源；进程 worker 的异常重启由 `worker_restart_limit` 控制。
