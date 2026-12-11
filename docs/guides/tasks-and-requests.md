# 任务与请求

pcrawl 把“业务任务”和“HTTP 请求”拆成两条独立队列。这样任务转换与请求下载互不阻塞，也让重试、去重和持久化各自落在合适的层级。

```text
start_urls
   │ 基类 start_tasks：每个 URL -> Task(payload={"url": url})
   ▼
TaskQueue ──claim Task──> start_requests(task, ctx) ──> RequestQueue
                                                          │
                                      claim Request -> 下载 -> callback / errback
```

## Task

`Task` 只承载业务字段，不包含 URL、headers、body 等 HTTP 语义。

```python
from pcrawl import Task

task = Task(
    route="shop-a",              # 可选，用于按 route 过滤会话
    payload={"sku": "A-1"},      # 业务数据
    priority=10,                 # queue_order="priority" 时生效
    max_retries=1,               # 覆盖 settings.task_max_retries
)
```

| 字段 | 说明 |
| --- | --- |
| `id` | 默认 UUID；重新入队时保持不变 |
| `route` | 业务路由；`Spider.session_routes()` 可限制会话只消费某些 route |
| `payload` | 任意可序列化字典 |
| `priority` | 优先级；同优先级内保持入队顺序 |
| `retries` / `max_retries` | 任务级重试计数与上限 |
| `created_at` | 创建时间戳 |

`start_tasks` 只能 yield `Task`。yield `Request` 或 `Item` 会抛 `TypeError`，这是为了强制把 HTTP 语义放进 `start_requests`。

## Request

```python
from pcrawl import Request

request = Request(
    url="https://example.com/list?page=2",
    method="GET",
    headers={"Referer": "https://example.com/"},
    callback=self.parse_list,
    meta={"timeout": 10},
    priority=5,
    route="shop-a",
)
```

| 字段 | 说明 |
| --- | --- |
| `url` | 完整 URL |
| `method` / `headers` / `body` | HTTP 请求信息；`body` 支持 `str` 或 `bytes` |
| `callback` / `errback` | 字符串、模块级函数、绑定方法或 `functools.partial` 包装；在 `Request` 构造时校验可移植性 |
| `meta` | 请求上下文；`timeout` 会覆盖 `download_timeout`，`robotstxt_bypass` 见下节 |
| `cb_kwargs` | 回调命名参数 |
| `priority` | 队列优先级；重试时按 `request_retry_priority_adjust` 调整 |
| `dont_filter` | 绕过请求去重 |
| `route` | 路由；`follow()` 默认沿用 |
| `retries` / `max_retries` | 请求级重试计数与上限 |
| `parent_task_id` | 关联的上游 Task；由框架自动填充 |

`Request` 没有请求级资源字段：租约与登录态都存在会话里（`ctx.session.leases` / `ctx.session.user`），见[资源会话](resources.md)。

`Response` 内置 parsel 选择器，并自动识别页面 `<base href>`：

```python
async def parse(self, response, ctx=None):
    title = response.css("h1::text").get()
    data = response.json()                    # JSON 响应
    next_url = response.urljoin("/page/2")
    yield response.follow(next_url, callback=self.parse_page)
    for request in response.follow_all(
        response.css("a.detail::attr(href)").getall(),
        callback=self.parse_detail,
    ):
        yield request
```

`follow()` 默认沿用当前请求的全部字段（`headers`、`errback`、`meta`、`cb_kwargs`、`route`、`priority`、`max_retries`），`method` 改为 `GET`、重试计数归零并生成新的请求 `id`；传入新的 `callback` 可覆盖。

cookie 不由请求携带：每个 worker 会话有一个 `ctx.session.cookies`，下载器发请求前自动把它合并进 `Cookie` 头；`response.cookies` 是本次响应的原始 `Set-Cookie` 头字符串元组（`tuple[str, ...]`），只反映这一跳。需要读累积的登录态时用 `ctx.session.cookies`，详见[资源会话](resources.md)。

路由继承容易踩坑：`start_requests(task, ctx)` 里新建的 `Request` **不会**继承 `task.route`，默认仍是 `""`，需要显式传 `route=task.route`；而 `follow()` 会自动沿用当前请求的 route。会话如何按 route 领取任务见 [队列与持久化：路由与亲和](queues.md#routes)。

## robots.txt

`ROBOTSTXT_OBEY` 默认关闭；开启后每个 worker 在发请求前检查目标站点的 robots.txt。

| 设置 | 默认 | 说明 |
| --- | --- | --- |
| `ROBOTSTXT_OBEY` | `False` | 为 `True` 时遵守 robots.txt |
| `ROBOTSTXT_CACHE_TTL` | `3600.0` | 同一 origin 解析结果的缓存秒数 |

- robots.txt 走同一个下载器：共用限速（throttle）与会话 cookie，因此不会绕过并发/延时设置；
- 判定为禁止的请求会直接 `ack`（不重试）、计 `request_robotstxt_forbidden` 并记一条 INFO 日志，不触发 `on_request_dropped`；
- robots.txt 缺失或不可读时按放行处理；
- 明确需要越过检查的请求（例如你确认允许的探测页）加标记即可：

```python
from pcrawl import Request

probe = Request(
    url="https://example.com/status",
    callback=self.parse_status,
    meta={"robotstxt_bypass": True},
)
```

## 生产入口

| 入口 | 作用 | 允许产出 |
| --- | --- | --- |
| `start_urls` | 最简入口；基类 `start_tasks` 生成 `Task(payload={"url": ...})` | URL 字符串 |
| `start_tasks(ctx=None)` | 自定义任务源；父进程后台流式生产，支持背压 | `Task` |
| `start_requests(task, ctx=None)` | 每个 Task 转成一个或多个 Request | `Request`、`Item`、`Task`、`Mapping` |
| `parse(response[, ctx])` | 默认回调 | `Request`、`Item`、`Task`、`Mapping` |

种子只有 `start_tasks` 一条路径：零参数 `start_requests` 形态已删除。重写 `start_tasks` 时，基类 `start_requests` 仍期望 `task.payload["url"]`；自定义 payload 请同时重写 `start_requests(task, ctx)`。

## 回调签名

回调、errback、中间件和 Pipeline 钩子都支持两种写法：

- Scrapy 风格：`parse(self, response)`、`process_request(request, spider)`；
- 需要上下文：在末尾加 `ctx` 参数，或使用名为 `ctx` / `context` 的参数。

写法由蜘蛛语法决定：`Spider` 的钩子用 `async def` / 异步生成器，`SyncSpider` 的钩子用 `def` / 生成器；混用会在类创建时抛 `TypeError`。`callback` / `errback` 支持字符串、模块级函数、绑定方法和它们的 `functools.partial`；跨进程队列会把它们序列化为 `module:qualname`、方法名或 partial 描述，lambda、局部函数与可调用对象在 process 模式入队时报 `ConfigError`；thread 模式在 claim 后把绑定方法/partial 重绑定到执行 worker。因此优先使用可导入的模块级函数或 Spider 方法。

## 去重、重试与 errback

请求入队时按 `METHOD + URL（去掉 fragment）+ body` 生成 SHA-1 指纹，由请求队列按指纹判重：

| 设置 | 默认 | 作用 |
| --- | --- | --- |
| `REQUEST_DEDUP_TTL` | `86400.0` | 指纹保留秒数；`<= 0` 表示整个运行期间都保留 |
| `REQUEST_DEDUP_CAPACITY` | `1_000_000` | 指纹表容量上限；超限时先清理过期项，再按插入顺序淘汰最旧指纹，`0` 表示不限制 |

- `Request(dont_filter=True)` 或 `put(..., skip_dedup=True)` 跳过判重；
- 被过滤的请求不入队、不触发回调，计 `request_filtered`；
- `nack` 重投不重新判重，因此重试不会被自己挡住。

Task 级去重默认关闭，按 `route + 规范化 payload` 生成指纹（不含 `id`、`created_at`、`retries`、`priority`）：

| 设置 | 默认 | 作用 |
| --- | --- | --- |
| `TASK_DEDUP_TTL` | `0.0` | Task 指纹保留秒数；`0` 关闭 Task 去重 |
| `TASK_DEDUP_CAPACITY` | `1_000_000` | 指纹表容量上限；淘汰规则与请求指纹相同，`0` 表示不限制 |

- `Task(dont_filter=True)` 跳过判重；被过滤的 Task 不入队，计 `task_filtered`；
- `nack` 重投与崩溃恢复重投不重新判重；
- process 模式的指纹表放在共享 `Manager` 字典里。

```python
from pcrawl import Settings

settings = Settings(
    request_max_retries=3,
    request_retry_delay=1.0,
    request_retry_http_codes=(429, 500, 502, 503, 504),
    request_retry_priority_adjust=-1,
    request_retry_max_delay=60.0,
    task_max_retries=2,
    request_dedup_ttl=3600.0,
    request_dedup_capacity=200_000,
)
```

- 网络异常和配置的 HTTP 状态码触发请求级重试；响应带 `Retry-After` 时优先使用，并被 `request_retry_max_delay` 截断。
- `Request(max_retries=...)` 覆盖单个请求的重试次数。
- 设置 `errback` 后，失败交给 errback，不再自动重试；errback 收到 `RequestFailure(request, exception, response, retries)`。
- 重试通过带延迟的 `nack` 重投（`delay > 0` 进入延迟队列），计 `request_retried`。
- 重试耗尽后 `ack` 并计 `request_dropped`，随后调用 `Spider.on_request_dropped(request, failure, ctx)` 并发送 `REQUEST_DROPPED` 信号。
- 回调抛异常且 `callback_exceptions_fatal=False` 时，本次结果被丢弃：`ack`、计 `request_failed` 与 `request_dropped`，同样走 `on_request_dropped` / `REQUEST_DROPPED`。
- task 重试耗尽时计 `task_dropped`，调用 `Spider.on_task_dropped(task, exc, ctx)` 并发送 `TASK_DROPPED`。
- 每个请求另外按域名计数：`domain.<host>.succeeded` / `failed` / `retried` / `dropped`；域名表最多 1000 个，超出的归入 `domain.other.*`。

完整判定顺序见 [错误处理](../reference/errors.md)，计数器清单见 [信号与统计](observability.md)。

## 队列契约与顺序

两个队列实现同一组方法：`put` / `claim` / `ack` / `nack` / `heartbeat` / `size`（另加 `open` / `close`）。

| 方法 | 语义 |
| --- | --- |
| `put(item)` | 入队；请求队列返回 `False` 表示被去重过滤 |
| `claim(routes=None, timeout=0.0)` | 领取一条或返回 `None`；`timeout=0` 为非阻塞 |
| `ack(item)` | 处理完成，移出在途表 |
| `nack(item, delay=0.0)` | 退回队列；`delay > 0` 进入延迟队列，不阻塞其他领取 |
| `heartbeat(ids)` | 续期在途条目的 deadline（共享内存队列） |
| `size()` | 未完成条目数，包含在途条目 |

投递语义是 **at-least-once**：claim 之后必须 `ack` 才算完成。共享内存队列把在途条目连同 deadline 放进 `Manager` 字典，worker 心跳停止、超时或崩溃后条目会被重新入队，因此同一条 task/request 可能被执行多次，业务侧需保证幂等。`inline` / `thread` 使用的内存队列在同一进程内没有崩溃恢复概念，`ack` 与 `heartbeat` 是空操作，重投只由 `nack` 触发；运行时退出前会把在途 claim 全部 `nack` 回队列。

`Settings(queue_order="priority")` 让两种队列都优先取 `priority` 大的条目，同优先级内保持入队顺序；默认 `"fifo"` 按入队顺序。

!!! note "流式生产与背压"
    `start_tasks` 在引擎启动后由后台任务流式消费：产出即入队，worker 可以边取边跑，不必等全部任务生成完。`task_seed_high_watermark`（默认 `1000`）在队列达到高水位时暂停生产，`0` 关闭背压。运行中继续生产可在回调里 yield `Task`；更细的播种语义见 [执行模式](execution-modes.md)。
