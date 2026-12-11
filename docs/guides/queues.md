# 队列与持久化

pcrawl 有两个独立队列：任务队列（`Task`）和请求队列（`Request`）。worker 在两者之间轮询，不会把 task 和 request 混在同一个队列里。

```mermaid
flowchart LR
    A[start_tasks] --> TQ[(Task Queue)]
    TQ --> W[Worker]
    W --> RQ[(Request Queue)]
    RQ --> W
    W -->|parse yields Request| RQ
    W -->|yield Task| TQ
    W -->|yield Item| P[Pipelines]
```

## 后端选择

队列后端由执行模式决定，不需要也不能通过设置项选择：

| 执行模式 | 后端 | 在途恢复 |
| --- | --- | --- |
| `inline` | `MemoryTaskQueue` + `MemoryRequestQueue` | 同进程内重试与延迟重投 |
| `thread` | 同上，线程安全 | 线程异常退出时由运行时显式 nack |
| `process` | `SharedMemoryTaskQueue` + `SharedMemoryRequestQueue`（`multiprocessing.Manager`） | 心跳续期 + 超时兜底 + worker 崩溃即时回收 |

pcrawl 只面向单机。0.3.0 移除了 Redis 队列与 `QUEUE_BACKEND` / `REDIS_URL` / `REDIS_KEY` / `VISIBILITY_TIMEOUT` 设置，配置这些键会在启动时报 `ConfigError`。需要跨机器分发时，把任务来源放在外部系统里，由 `start_tasks()` 统一取回即可。

## 队列契约

两个队列实现同一组方法：

| 方法 | 语义 |
| --- | --- |
| `put(item)` | 入队；请求队列返回 `False` 表示被去重过滤 |
| `claim(routes=None, timeout=0)` | 领取一条；`timeout=0` 为非阻塞 |
| `ack(item)` | 处理完成，移出在途表 |
| `nack(item, delay=0)` | 退回队列；`delay>0` 进入延迟队列，不阻塞其他领取 |
| `heartbeat(ids)` | 续期在途条目的 deadline（进程模式） |
| `size()` | 未完成条目数，包含在途条目 |
| `ready_size()` | 尚未领取的条目数，不含在途条目 |
| `claimed_count()` | 累计领取成功次数，用于背压判断队列是否在消费 |

请求队列支持背压：设置 `request_high_watermark`（默认 `0` 关闭）后，生产新请求前若 `ready_size()` 达到高水位，worker 暂停生产，并在一个轮询周期内没有新领取时恢复，防止所有 worker 同时生产把队列撑爆。只有多 worker 才有意义：单 worker 生产者即消费者，阀门会跳过。

投递语义是 **at-least-once**：进程崩溃、超时回收、延迟重投都可能让同一条 task/request 被执行多次，业务侧按需保证幂等。

## 任务队列

`Task` 是业务单元，不含 HTTP 字段：

```python
from pcrawl import Spider, Task


class ListSpider(Spider):
    async def start_tasks(self, ctx=None):
        for page in range(1, 51):
            yield Task(route="list", payload={"page": page}, priority=10)
```

| 字段 | 说明 |
| --- | --- |
| `id` | 默认 `uuid4().hex`，也是队列在途表的主键 |
| `route` | 路由名，配合 `session_routes()` 做亲和调度 |
| `payload` | 业务数据，需可 JSON 序列化 |
| `priority` | 仅 `queue_order="priority"` 生效，数值越大越先出队 |
| `retries` / `max_retries` | 已重试次数和覆盖值 |
| `created_at` | 创建时间 |

task 的 `start_requests` 成功返回后即 ack；抛异常走重试，`IgnoreRequest` 直接 ack 并记 `task_ignored`。

## 请求队列

`Request` 是 HTTP 工作单元，支持从回调继续产出：

```python
async def parse(self, response, ctx=None):
    for href in response.css("a::attr(href)").getall():
        yield response.follow(href, callback=self.parse_detail)
```

| 字段 | 说明 |
| --- | --- |
| `url` / `method` / `headers` / `body` | 请求内容 |
| `callback` / `errback` | 字符串、模块级函数、绑定方法或 `functools.partial`；thread/process 会重绑定绑定方法 |
| `meta` / `cb_kwargs` | 透传数据与回调参数 |
| `priority` | 越大越先出队（priority 模式） |
| `dont_filter` | 跳过去重 |
| `route` | 路由名，决定会话亲和 |
| `retries` / `max_retries` | 重试状态 |

### 去重

请求入队时按 `method + url + body` 生成指纹：

| 设置 | 默认 | 作用 |
| --- | --- | --- |
| `REQUEST_DEDUP_TTL` | `86400.0` | 指纹保留秒数；`<=0` 表示不按时间过期 |
| `REQUEST_DEDUP_CAPACITY` | `1_000_000` | 指纹表容量上限；写满后按最旧优先淘汰，`0` 表示不限制 |

- `request.dont_filter=True` 或 `put(..., skip_dedup=True)` 跳过判重；
- 共享内存后端把指纹表放在 `Manager` 字典里，process 模式的所有 worker 共享同一份；
- 被去重过滤的请求不会重新入队，也不会触发回调；stats 记为 `request_filtered`。

Task 队列同样支持去重，默认关闭：`TASK_DEDUP_TTL=0`。开启后按 `route + payload` 生成指纹（不含 `id`/`created_at`/`retries`/`priority`），`Task(dont_filter=True)` 跳过判重，被过滤的任务计 `task_filtered`；`nack` 重投与崩溃恢复重投不重新判重。容量由 `TASK_DEDUP_CAPACITY` 控制（默认 `1_000_000`）。

## 排序

| `queue_order` | 行为 |
| --- | --- |
| `fifo` | 按入队顺序 |
| `priority` | 先比 `priority`（大者优先），同优先级保持入队顺序 |

重试请求会把 `priority` 加上 `request_retry_priority_adjust`（默认 `-1`），避免失败请求挤占新请求。

`priority` 模式在入队时维持有序表：无路由过滤的 `claim` 直接取队首，单次领取成本与队列深度基本无关（共享内存后端 5 万条深度下仍在千次/秒量级），代价转移到入队侧的 O(log n) 插入。带 `routes` 过滤的领取会线性扫描有序表，路由过滤较窄、队列很深时领取会比无过滤慢。

## 重试与在途恢复

| 设置 | 默认 | 作用 |
| --- | --- | --- |
| `REQUEST_MAX_RETRIES` | `2` | 请求默认最大重试次数 |
| `REQUEST_RETRY_DELAY` | `1.0` | 基础重试延迟 |
| `REQUEST_RETRY_MAX_DELAY` | `60.0` | `Retry-After` 延迟上限 |
| `REQUEST_RETRY_HTTP_CODES` | `(429, 500, 502, 503, 504)` | 视为失败的状态码 |
| `TASK_MAX_RETRIES` | `3` | 任务默认最大重试次数 |
| `TASK_RETRY_DELAY` | `1.0` | 任务重试延迟 |
| `INFLIGHT_TIMEOUT` | `300.0` | 进程模式在途条目的 deadline 时长 |
| `WORKER_RESTART_LIMIT` | `1` | 进程模式 worker 崩溃后的重启次数上限 |
| `CLAIM_POLL_INTERVAL` | `0.2` | 空队列轮询间隔 |

- `nack(delay>0)` 的延迟重试不阻塞领取：内存/共享内存队列使用延迟表，按到期时间提升；`*_retry_delay` 再长也不会让 worker 空睡。
- `process` 模式 claim 后把条目写入共享的 `processing` 与 `deadline` 表，并打上 worker 归属标记。worker 侧心跳按 `INFLIGHT_TIMEOUT / 3` 周期续期。
- worker 崩溃时，引擎立即发现进程退出并**按归属标记把它的在途条目全部重投**，然后启动替补 worker，不必等待 `INFLIGHT_TIMEOUT`。
- 心跳意外中断（例如整机挂起、引擎失联）时，deadline 到期后由仍在运行的 worker 在例行回收中重投，作为兜底。
- `size()` 把在途条目计入未完成工作，避免替补 worker 把“别人崩溃留下的在途条目”误判为任务已做完。
- HTTP `Retry-After` 优先于固定延迟，并受 `request_retry_max_delay` 限制。
- 有 `errback` 的请求失败时交给 errback，不自动重试；errback 自己 yield 的 Request 会正常入队。

## 路由与亲和 {: #routes }

`route` 是字符串标签。`Spider.session_routes(ctx)` 返回该会话可领取的 route 集合，worker 的 Task/Request claim 都按它过滤，适合让持有特定账号、浏览器或代理的会话只处理对应工作：

```python
async def session_routes(self, ctx):
    return {f"account:{ctx.session.user['account']['id']}"}
```

`SyncSpider` 写出同名同步版本即可（`def start_tasks(self, ctx=None)`、`def session_routes(self, ctx)`），回调、中间件与 Pipeline 同理。

| 返回值 | 领取范围 |
| --- | --- |
| `None` 或不返回 | 不限路由 |
| `set()` | 也是不限（空集合是假值，不是“什么都不领”） |
| `{"a", "b"}` | 只领 `route` 恰好等于 `a` 或 `b` 的 Task 与 Request，区分大小写 |

要点：

- 每个会话在 `open_session` 之后、claim 之前调用一次；会话重建时会重新计算，因此可以跟随新租到的账号。
- Task/Request 的 `route` 默认都是 `""`，受限会话不会领取空 route 的条目。
- `start_requests` 里新建的 `Request` 不继承 `task.route`，要显式写 `route=task.route`；`Response.follow()` 会自动继承当前请求的 route。
- 所有会话都受限时，没有任何会话覆盖的 route 会一直留在队列里空转（`keep_alive=False` 也只是反复重建会话），需要兜底会话返回 `None` 或保证覆盖所有 route。

完整语义（调用时机、异常影响、示例）见 [Spider.session_routes](../reference/spider.md#session_routesctx)。

## 自定义队列

`CrawlerEngine` 接受外部队列：

```python
from pcrawl import CrawlerEngine, MemoryTaskQueue, MemoryRequestQueue

engine = CrawlerEngine(
    Spider,
    task_queue=MemoryTaskQueue(),
    request_queue=MemoryRequestQueue(),
)
```

队列需实现 `open` / `close` / `put` / `claim` / `ack` / `nack` / `heartbeat` / `size`。`process` 模式只接受 `SharedMemoryTaskQueue` / `SharedMemoryRequestQueue`：worker 在子进程里运行，必须通过共享内存访问同一份数据，其他实现会在启动时报 `ConfigError`。

## 持久化边界

- 队列只保存 JSON：`Task.payload`、`Request.meta`、`cb_kwargs` 必须可序列化。
- `Request.callback/errback` 只能是字符串、模块级函数、绑定到 spider 的方法或它们的 `functools.partial`。`thread` 模式在 claim 后把绑定方法与 partial 转成可解析形式，交给执行线程的 Spider；`process` 模式在入队序列化时完成同样的事，lambda、局部函数与可调用对象在此时报 `ConfigError`。
- 队列不做磁盘持久化：进程退出时队列数据随 `Manager` 一起释放。需要跨运行续跑时，把断点写入外部存储，由 `start_tasks()` 在下次启动时恢复。
- 资源句柄、浏览器对象、数据库连接不要放进 `Task.payload` 或 `Request.meta`；会话状态放 `ctx.session.user`，进程内可用。
