# Spider 钩子

`Spider` 子类通过类属性和钩子方法描述采集流程。所有钩子同步/异步均可，返回值按各方法约定处理。

## 类属性

| 属性 | 默认 | 说明 |
| --- | --- | --- |
| `execution_mode` | `"inline"` | 由基类决定，不要手改 |
| `name` | 类名 | 发现注册名（`pcrawl crawl <name>`）、worker id 与 logger 后缀；发现只认类级 `name` |
| `start_urls` | `()` | 基础 `start_tasks` 使用的 URL 元组 |
| `settings` | — | 旧接口；仍定义该属性会在构造引擎时报 `ConfigError`，请改用 `custom_settings` |
| `custom_settings` | `{}` | Scrapy 风格的 per-spider 覆盖 |

`logger` 是带 `spider` 字段的 `logging.LoggerAdapter`，logger 名为 `pcrawl.spider.<name>`：

```python
self.logger.info("handling %s", response.url)
```

模式基类：

| 基类 | `execution_mode` |
| --- | --- |
| `Spider` | `inline` |
| `AsyncSpider` | `async` |
| `MultiThreadSpider` | `thread` |
| `MultiProcessSpider` | `process` |

## 生命周期

```mermaid
sequenceDiagram
    participant E as Engine
    participant S as Spider
    E->>S: start_resources(purser_runtime)
    E->>S: open_spider()
    Note over E,S: 启动队列与 worker
    loop 每个 worker 会话
        E->>S: open_session(session)
        E->>S: start_tasks() / start_requests(task)
        E->>S: parse(response[, ctx], **cb_kwargs)
        E->>S: close_session(session, reason)
    end
    E->>S: close_spider(reason)
```

## 方法与调用时机

### `start_resources(purser_runtime, ctx=None)`

启动阶段调用一次。`purser_runtime` 是与 `Purser` 同形的 `PurserRuntime` 门面；与原生 purser 相比只有三点不同：引擎代管构造/启动/关闭、租约走回调侧的 `ctx.get_pool().acquire()` / `session.acquire()` / `session.lease()` / `Request.resources`、它是 pcrawl 的选择器而非 purser 自带类型。`start_resources` 本身只有 `ResourceContext`，没有 session，不提供 `get_pool()`：

```python
async def start_resources(self, purser_runtime):
    account = purser_runtime.create_pool("account", "account", config={"max_slots": 1})
    await account.upsert(records, import_validate="on_import")
```

- 不返回值；返回非 `None` 会报 `ConfigError`；
- 用 `purser_runtime.register_adapter()` / `create_pool()` 完成适配器与池声明，返回的池对象直接提供 `upsert()`、`stats()` 等 purser 原生方法；
- 不支持旧的 `Spider.resources` 类变量；
- 在 `open_spider` 之前、worker 启动之前执行。

### `open_spider()`

worker 启动前调用一次，所有模式都只在父实例执行。`thread` / `process` 的每个 worker 另有独立 Spider 实例，worker 初始化应放在 `open_session`。

### `start_tasks(ctx=None)`

产出入队 `Task`。基础实现把每个 `start_urls` 变成 `Task(payload={"url": ...})`。

```python
def start_tasks(self):
    for row in load_rows():
        yield Task(payload=row)
```

- 只允许 `Task`；返回 `Request` / `Item` 会抛 `TypeError`；
- 该钩子在父进程的 seed 会话中执行，会话资源租约在结束后释放；
- 引擎在后台流式消费：产出即入队，`task_seed_high_watermark > 0` 时队列达到高水位暂停生产（`0` 关闭背压）；
- 抛出的异常会中断运行并以 `close_reason="error"` 上抛。

### `start_requests(task=None, ctx=None)`

把 task 转成零个或多个结果。支持调用形状：

- `start_requests()`：Scrapy 风格，只能 yield `Request`，由引擎预填请求队列；
- `start_requests(task)`；
- `start_requests(task, ctx)`。

零参数形式在父实例的 seed 阶段执行一次；它产出的绑定方法回调会在被 claim 时重绑定到执行 worker。带 task 的形式在执行 worker 上运行。

零参数形式即“种子钩子”：启用后 `start_urls` 与基类 `start_tasks` 不再播种，只能 yield `Request`；与自定义 `start_tasks` 同用会在构造引擎时抛 `ConfigError`。

每个 task 的结果可以包含 `Request`、`Item`、`Mapping` 或 `Task`：

```python
def start_requests(self, task, ctx):
    if task.payload.get("direct"):
        yield Item(source="inline", **task.payload)
        return
    yield Request(task.payload["url"], callback=self.parse)
```

基础实现要求 `task.payload["url"]`；自定义 payload 时覆写该方法。

### `parse(response, ctx=None, **cb_kwargs)`

默认回调。可 yield `Request`、`Item`、`Mapping`、`Task`，或返回异步生成器。

```python
def parse(self, response, ctx=None):
    yield Item(url=response.url, status=response.status)
```

回调签名还支持 `callback(response, **cb_kwargs)` 与 `callback(response, ctx, **cb_kwargs)`；带 `ctx` 时会自动注入。

### `open_session(session, ctx=None)` / `close_session(session, reason, ctx=None)`

每个 worker 会话开始/结束时调用：

```python
async def open_session(self, session, ctx):
    account = await ctx.get_pool("account").acquire({"use_limit": 10})
    session.user["client"] = Client(account.payload)

def close_session(self, session, reason, ctx):
    session.user["client"].close()
```

- session 租约在 `open_session` 中按需 `acquire`；请求级资源不在这里；
- `open_session` 抛 `ResourceInvalid(outcome)` 会按该 outcome 归还租约并重建会话；
- 需要轮换账号但不想打断当前流程时，用 `ctx.invalidate(outcome)`（或 `session.invalidate(outcome)`）：当前 task/request 收尾后回收会话；
- 浏览器登录等长阻塞的同步工作请用 `await asyncio.to_thread(...)` 包一层，否则会阻塞 worker 事件循环，导致租约心跳迟到甚至失联；
- `close_session` 抛异常只记日志，租约仍会释放；
- `thread` / `process` 模式下每个 worker 的 Spider 实例各调用一次。

### `session_routes(session, ctx=None)`

会话级路由过滤器：决定这个 worker 会话能从哪些 route 上领取 Task 和 Request。

```python
def session_routes(self, session, ctx=None) -> set[str] | None:
    account = session.user["account"]
    return {account["id"]}
```

**调用时机**

- 每个 worker 会话在 `open_session` 成功之后、第一次 claim 之前调用一次，因此可以直接用 `open_session` 写进 `session.user` 的状态（账号、浏览器、代理等）计算路由。
- 会话因空闲超时、`ResourceInvalid` 结束并重建时，新会话会重新调用一次，路由可以随新租到的账号变化。
- 同步、异步实现都支持；函数声明了 `ctx` 参数时注入 `SpiderContext`。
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
- 重试、`nack` 重新入队不改变 route，条目回到原 route 桶。

**两个常见坑**

1. `start_requests(task, ctx)` 里直接 `yield Request(...)` **不会**继承 `task.route`，新请求的 route 仍是 `""`。给路由任务产请求时要显式写 `Request(url, route=task.route)`；只有 `Response.follow()` 会自动沿用当前请求的 route。
2. 如果所有会话都返回受限集合，任何集合都不包含的 route（包括 `""`）会永远无人领取：`keep_alive=False` 时 worker 也只会反复重建会话空转等待。要么保证每个可能出现的 route 都有会话覆盖，要么保留一个返回 `None` 的兜底会话。

**示例：按账号亲和**

```python
class AccountSpider(MultiThreadSpider):
    name = "account"

    def start_tasks(self):
        for account in ACCOUNTS:
            yield Task(route=account["id"], payload={"url": "https://example.com/list"})

    def session_routes(self, session, ctx=None):
        return {session.user["account"]["id"]}   # 只领取本会话所租账号的任务

    def start_requests(self, task, ctx):
        yield Request(task.payload["url"], route=task.route)  # 请求必须带上同一 route

    def parse(self, response, ctx=None):
        yield response.follow("/next", callback=self.parse)   # follow 自动继承 route
```

“一个会话 = 一个账号/浏览器”的登录类场景就靠这个钩子保证任务落到持有对应账号的会话上；Redis 后端把 route 当作分桶键（`<prefix>:tasks:queue:<route>`，空 route 是 `...:queue:`），memory 后端匹配语义一致。更多调度视角见 [队列与调度](../guides/queues.md#路由与亲和)。

### `bind_resource(request, name, handle, ctx=None)`

请求级资源获取后调用。默认写入 JSON 安全快照：

```python
request.meta["pcrawl_resources"][name] = {
    "resource_id": handle.resource_id,
    "payload": handle.payload,
    "tags": sorted(handle.tags),
}
```

快照会随 `Response.follow()` 复制、随请求队列序列化，因此不能放活的 lease 或资源对象；采集期通过 `ctx.get_lease(name)` 取 live `LeaseHandle`。可覆写为客户端需要的结构。

### `on_task_error(task, exc, ctx)`

task 失败、决定重试或丢弃之前调用。用于记录失败原因；自身异常只记日志。

### `close_spider(reason)`

worker 全部结束后在父实例调用一次。`reason` 取值：

| 值 | 含义 |
| --- | --- |
| `finished` | 正常完成 |
| `error` | 运行抛出未捕获异常 |
| `CloseSpider.reason` | 主动关闭时传入的原因 |

## 上下文对象

### `PurserRuntime`

`start_resources` 收到的门面，与 `Purser` 同形；它是 pcrawl 的选择器，不是 purser 自带类型，未声明池时不导入 purser。详见 [资源会话](../guides/resources.md)。

### `SpiderContext`

回调、资源钩子、`start_tasks`、`on_task_error` 可用：

| 字段/方法 | 说明 |
| --- | --- |
| `spider` / `settings` / `session` | 当前实例、配置、会话 |
| `resources` | worker 侧 `ResourceManager` |
| `stats` / `signals` | 当前 worker 的统计与信号 |
| `worker_id` | worker 标识 |
| `runtime` / `downloader` | 内部运行时与下载器 |
| `ctx.get_lease(name)` | 取 live `LeaseHandle`；请求级优先，其次会话级 |
| `ctx.get_pool(name)` | `ManagedPool`；管理方法转发底层池，租约方法登记到 session/request |
| `ctx.request_leases` | 当前请求的租约快照 |
| `ctx.invalidate(outcome)` | 标记会话租约 outcome，并在当前条目结束后回收会话 |
| `ctx.user` | `session.user` 的快捷方式 |

### `WorkerSession`

| 字段/方法 | 说明 |
| --- | --- |
| `id` / `worker_id` | 会话与 worker 标识 |
| `leases` | 逻辑名 → `LeaseHandle` |
| `user` | worker 本地可变状态 |
| `get(name)` / `session[name]` | 获取租约，缺失抛 `KeyError` |
| `acquire(pool, req=None, **overrides)` | 获取 session 租约；`req` 接受 `AcquireRequest` / mapping |
| `lease(pool, req=None, **overrides)` | 异步上下文管理器；退出时释放本次新建的租约 |
| `release(name, outcome=None, used=None)` | 释放单个租约 |
| `invalidate(outcome)` | 标记会话内全部租约为该 outcome；当前条目收尾后回收会话（不抛异常） |
| `invalidated` / `lease_lost` | 已调用 `invalidate` / 心跳发现租约失效；worker 在安全点重建会话 |
| `start_heartbeat(interval)` / `stop_heartbeat()` | 手动控制续租 |
