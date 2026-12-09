# 信号与统计

pcrawl 提供两个观测面：`Stats` 计数器与 `SignalManager` 事件。它们都不依赖外部监控系统，接入 Prometheus、日志或告警由你在钩子里完成。

## 统计计数器

`Stats` 是线程安全的小型计数器，支持 `inc`、`set`、`get`、`snapshot`、`merge`：

```python
from pcrawl import CrawlerEngine, Stats

stats = Stats()
engine = CrawlerEngine(MySpider, stats=stats)
result = engine.run()          # 无注入时引擎自己创建并返回快照
print(stats.snapshot())
```

`engine.run()` / `run_async()` 的返回值就是最终 `Stats.snapshot()`：

```python
{
    "task_received": 100,
    "task_succeeded": 100,
    "task_retried": 0,
    "task_dropped": 0,
    "task_ignored": 0,
    "request_received": 523,
    "request_succeeded": 510,
    "request_failed": 2,
    "request_dropped": 1,
    "request_retried": 10,
    "request_resource_retried": 3,
    "request_ignored": 0,
    "request_filtered": 7,
    "item_scraped": 498,
    "log_count/INFO": 2,
    "log_count/WARNING": 1,
}
```

| 计数器 | 含义 |
| --- | --- |
| `task_received` | worker 从任务队列取到 task |
| `task_succeeded` | `start_requests` 正常返回并 ack |
| `task_retried` | task 失败后放回队列等待重试 |
| `task_dropped` | task 超过最大重试次数并 ack |
| `task_ignored` | task 的 `start_requests` 抛 `IgnoreRequest` |
| `request_received` | worker 取到 request |
| `request_succeeded` | 下载与回调都完成并 ack |
| `request_failed` | 失败尝试计一次：交给 errback，或回调抛异常（非致命时 ack 后继续） |
| `request_dropped` | request 超过最大重试次数并 ack |
| `request_retried` | request 放回队列等待重试 |
| `request_resource_retried` | 请求级资源暂不可用，request 放回队列等待资源 |
| `request_ignored` | 请求阶段抛 `IgnoreRequest` |
| `request_filtered` | 请求被去重过滤，或回调 yield 的请求被过滤 |
| `item_scraped` | Item 经过全部 Pipeline 后计数 |
| `log_count/<LEVEL>` | 引擎运行期间产生的各等级日志条数（`LOG_ENABLED=False` 时不统计） |

注意：

- 没有 `task_failed` 计数器；task 失败通过 `task_retried` / `task_dropped` 和 `TASK_FAILED` 信号观测。
- request 的终态区分两种：交给 errback 计 `request_failed`，重试耗尽丢弃计 `request_dropped`。
- `TASK_FAILED` / `REQUEST_FAILED` 信号在每次失败尝试时触发（包括之后会被重试的失败）；终态用 `*_retried` / `*_dropped` 计数区分。
- HTTP 状态码在 `request_retry_http_codes` 内时，无 errback 则先重试，最终丢弃才计 `request_dropped`。
- 请求级资源获取失败走独立的 `request_resource_retried`，不消耗 `Request.retries` 的 HTTP 重试预算，也不调用 errback；单独计数超过 `request_max_retries` 后丢弃。
- 下载异常若被中间件恢复为 `Response`，不会计 `request_failed` / `request_dropped`。
- `Stats` 只存在于当前进程；`process` 模式下每个子进程各有一份，按 `process_stats_interval` 秒向父进程发送增量，退出时再合并剩余部分。

在 Spider 内可以直接使用上下文里的计数器：

```python
def parse(self, response, ctx):
    ctx.stats.inc("pages_with_items")
    yield Item(url=response.url)
```

## 信号

信号处理器按连接顺序执行，支持同步或异步函数。处理器异常只记录日志，不会中断采集：

```python
from pcrawl import (
    CrawlerEngine,
    ITEM_SCRAPED,
    REQUEST_FAILED,
    SESSION_OPENED,
    SPIDER_CLOSED,
    SPIDER_OPENED,
    TASK_FAILED,
)

engine = CrawlerEngine(MySpider)


def on_open(spider):
    print("opened", spider.name)


def on_item(item, worker_id):
    print(worker_id, item.get("url"))


def on_task_failed(task, exception, worker_id):
    print("task failed", task.id, type(exception).__name__)


def on_request_failed(request, exception, response, worker_id):
    print("request failed", request.url, response.status if response else exception)


engine.signals.connect(SPIDER_OPENED, on_open)
engine.signals.connect(ITEM_SCRAPED, on_item)
engine.signals.connect(TASK_FAILED, on_task_failed)
engine.signals.connect(REQUEST_FAILED, on_request_failed)
```

处理器按关键字接收参数，签名必须接受对应信号传入的键：

| 信号 | 参数 |
| --- | --- |
| `SPIDER_OPENED` | `spider` |
| `SPIDER_CLOSED` | `spider`, `stats` |
| `WORKER_STARTED` | `worker_id`, `spider` |
| `WORKER_STOPPED` | `worker_id`, `spider` |
| `SESSION_OPENED` | `worker_id`, `session` |
| `SESSION_CLOSED` | `worker_id`, `session` |
| `TASK_RECEIVED` | `task`, `worker_id` |
| `TASK_SUCCEEDED` | `task`, `worker_id` |
| `TASK_FAILED` | `task`, `exception`, `worker_id` |
| `REQUEST_RECEIVED` | `request`, `worker_id` |
| `REQUEST_SUCCEEDED` | `request`, `worker_id` |
| `REQUEST_FAILED` | `request`, `exception`, `response`, `worker_id` |
| `ITEM_SCRAPED` | `item`, `worker_id` |

`disconnect(signal, handler)` 可移除处理器。也可以在组件里直接使用上下文：

```python
async def process_item(self, item, spider, ctx):
    ctx.stats.inc("pipeline_items")
    await ctx.signals.send("custom_event", item=item)
```

`ctx.signals` 与 `ctx.stats` 指向当前 worker 的实例，适合组件内部埋点。

### 各模式的可见性

| 模式 | 统计 | 信号 |
| --- | --- | --- |
| `inline` / `async` | 与引擎共享 | 与引擎共享 |
| `thread` | 线程安全共享 | 与引擎共享，处理器可能并发执行 |
| `process` | 子进程结束时合并到父进程 | **子进程内不调用父进程连接的处理器** |

`process` 模式下 `SPIDER_OPENED` / `SPIDER_CLOSED` 仍在父进程触发；`WORKER_*`、`SESSION_*`、`TASK_*`、`REQUEST_*`、`ITEM_SCRAPED` 发生在子进程内，父进程注册的处理器收不到。需要跨进程观测时，用 Redis/消息队列或日志落盘，而不是依赖 `SignalManager`。

## 日志

日志由 `pcrawl.log.configure_logging(settings)` 安装：第三方 logger 级别走 `dictConfig`，根 handler 按 `LOG_*` 配置。CLI `crawl` 会自动调用；以库方式运行时在 `engine.run()` 前调用一次：

```python
from pcrawl import CrawlerEngine, configure_logging

engine = CrawlerEngine(MySpider)
configure_logging(engine.settings)
stats = engine.run()
```

| 设置 | 默认 | 说明 |
| --- | --- | --- |
| `LOG_ENABLED` | `True` | `False` 时 root handler 为 `NullHandler` |
| `LOG_FILE` | `None` | 设置后写文件，否则写 stderr |
| `LOG_FILE_APPEND` | `True` | `False` 时每次运行截断 |
| `LOG_FORMAT` | `%(asctime)s [%(name)s] %(levelname)s: %(message)s` | 可引用 `%(spider)s` |
| `LOG_DATEFORMAT` | `%Y-%m-%d %H:%M:%S` | 时间格式 |
| `LOG_ENCODING` | `utf-8` | 文件编码 |
| `LOG_LEVEL` | `INFO` | handler 级别 |
| `LOG_LEVELS` | `{}` | 覆盖第三方 logger，如 `{"httpx": "DEBUG"}` |
| `LOG_SHORT_NAMES` | `False` | `pcrawl.engine` 显示为 `pcrawl` |
| `LOG_STDOUT` | `False` | 把 stdout 重定向到日志 |
| `LOG_INSTALL_ROOT_HANDLER` | `True` | 是否安装 root handler |
| `LOG_FORMATTER` | `pcrawl.logformatter:LogFormatter` | 请求 crawled/dropped 格式 |

| logger | 内容 |
| --- | --- |
| `pcrawl.engine` | 资源后端、队列、supervisor 生命周期 |
| `pcrawl.runtime` | task/request 重试与丢弃 |
| `pcrawl.queue` | 队列异常 |
| `pcrawl.resources` | 租约、心跳、资源异常 |
| `pcrawl.signals` | 处理器失败 |
| `pcrawl.middleware` / `pcrawl.pipeline` | 组件失败 |
| `pcrawl.spider.<name>` | `Spider.logger`（带 `spider` 字段的 `LoggerAdapter`） |

`Spider.logger` 写入的记录带 `spider` 字段，`%(spider)s` 在非 spider 记录中显示为 `-`：

```python
class MySpider(Spider):
    def open_spider(self):
        self.logger.info("opening %s", self.name)
```

请求级日志由 `LogFormatter` 产出：成功响应记 DEBUG `Crawled (<status>) <url> (referer: <referer>)`，最终丢弃记 WARNING `Dropped <url>: <reason>`。想在日志里看到 `Crawled` 需要 `LOG_LEVEL=DEBUG`。

`STATS_INTERVAL > 0` 时周期输出一行统计，包含请求数、Item 数、重试数和丢弃数：

```text
Crawled 10 requests, scraped 10 items (retries: 0, dropped: 0)
```

`inline` / `async` / `thread` 由父进程输出；`process` 模式由各子进程各自输出。所有记录同时计入 `log_count/<LEVEL>`。

`process` 模式下每个子进程各自打开 `LOG_FILE` 追加写，字节级行可能交错，不保证单一有序文件。
