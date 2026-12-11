# 错误处理

## 异常层次

pcrawl 自己的异常只有以下几类；资源相关异常全部来自 purser，不转发、不重命名：

```text
PcrawlError
├── ConfigError
│   └── SyntaxMismatch
├── UsageError
├── QueueError
├── WorkerError
├── ResourceUnavailable
├── IgnoreRequest
└── CloseSpider
```

| 异常 | 何时出现 | 运行时行为 |
| --- | --- | --- |
| `ConfigError` | 设置非法、钩子形态与蜘蛛语法不符、(语法, 模式) 门面不匹配、缺少池、默认 `start_requests` 缺 `url` | 启动失败或当前回调失败 |
| `SyntaxMismatch` | 回调、errback、中间件、管道、统计导出器、信号处理器与蜘蛛语法不符（双向） | 永远致命：重试、丢弃、信号发送等隔离路径都会重新抛出 |
| `UsageError` | CLI 用法问题：缺项目、未知 spider、目标已存在、非法名字 | `main()` 打印 `Error: ...` 到 stderr 并返回 `1`，不带 traceback |
| `QueueError` | 队列操作失败（`put` / `claim` / `ack` / `nack` / `heartbeat`） | 向上抛出 |
| `WorkerError` | `process` 模式下 worker 进程异常退出，且重启次数已超过 `worker_restart_limit` | 停止剩余 worker 后由 `run()` 抛出 |
| `ResourceUnavailable` | 运行正常收尾但队列仍有未完成条目（典型场景：worker 重试耗尽仍打不开会话） | 由 `run()` 抛出，避免把积压误报为 `finished` |
| `IgnoreRequest` | 中间件或回调主动跳过 | ack 当前条目，计入 `request_ignored` / `task_ignored` |
| `CloseSpider` | 主动关闭 | ack 当前条目，按 `reason` 优雅停止 |

## 资源异常（purser）

pcrawl 直接使用 `purser` 的异常类型，识别下面两组：

| 分组 | purser 异常 | 框架动作 |
| --- | --- | --- |
| 暂无资源 | `PoolEmpty`、`PoolExhausted`、`QuotaExceeded`、`NoSuitableResource` | 等待 0.5 秒后重试打开会话，最多 `resource_retries` 次；超过后若队列仍有待处理条目则抛 `ResourceUnavailable`，否则 worker 退出 |
| 租约丢失 | `LeaseLost`、`LeaseExpired`、`LeaseRevoked` | 回收当前会话，当前 task/request 直接回队列；不消耗任务/请求重试预算 |
| 用量到顶 | `LeaseLimitReached` | 以 `QUOTA_EXHAUSTED` 回收会话，当前条目回队列；不消耗重试预算 |

其他 purser 异常（`PoolNotFound`、`BadConfig`、`PoolExists` 等）原样上抛：配置错误按普通异常处理，通常会终止运行。

### 归还结果与封禁

purser 把“这次使用的结论”和“资源本身的状态”分开，pcrawl 不做合并，但租约提供了把两者合起来的一步式 `ban`：

```python
from purser import UsageOutcome


async def start_requests(self, task, ctx):
    lease = ctx.session.leases["account"]
    try:
        yield await fetch(task, lease)
    except LoginRejected:
        await lease.ban(reason="login rejected")
        await ctx.invalidate(UsageOutcome.BANNED)
```

- `release(outcome=...)` 只记录这次租约的结果；
- `await lease.ban(reason=...)` 以 `UsageOutcome.BANNED` 归还租约、把资源移出可租集合，并撤销该资源上其他仍存活的租约；资源已经是 `BANNED` / `ARCHIVED` 时返回 `False`；
- `await ctx.invalidate(outcome)` 不抛异常：当前 task/request 正常收尾后关闭会话并重新 `open_session`，从池中拿到下一个资源。

需要**当前条目立即重试**时，直接抛普通异常（走任务/请求重试），或抛出 purser 的租约异常让框架重建会话并原样重投。

### 会话打开与续租

- `open_session` 中 `pool.acquire(...)` 抛出的“暂无资源”异常由 worker 按 `resource_retries` 重试；
- `open_session` 中抛出的“租约丢失”异常记一条警告并重试；
- `open_session` 抛出 `CloseSpider` 时正常关闭 worker；
- 其他异常按普通 worker 错误上抛，`close_reason="error"`。

租约的续租由 purser 自己负责（租约 TTL、心跳、`use_limit` 判定都在池内）。需要手动续租时直接调用 `await lease.renew(used=...)`；被拒绝时 purser 抛对应异常，pcrawl 按“租约丢失”处理。

### `CloseSpider`

```python
CloseSpider(reason="cancelled")
```

`reason` 会传给 `Spider.close_spider(reason)`。抛出的 task/request 不会重试。

### `IgnoreRequest`

用于“跳过但不视为失败”：

```python
from pcrawl import IgnoreRequest


async def parse(self, response, ctx=None):
    if "login" in response.url:
        raise IgnoreRequest()
    yield Item(url=response.url)
```

## 重试与 errback

### 请求

| 失败来源 | 有 `errback` | 无 `errback` |
| --- | --- | --- |
| 下载异常 | 调用 errback，ack，计 `request_failed` | 未超限则 `nack` 延迟重投（计 `request_retried`），否则 `ack`、计 `request_dropped`，调用 `on_request_dropped` 并发送 `REQUEST_DROPPED` |
| 状态码命中 `request_retry_http_codes` | 同上 | 同上，延迟优先取 `Retry-After`（被 `request_retry_max_delay` 截断） |
| 回调里抛租约丢失异常 | — | 回收会话，请求原样重新入队（计 `request_retried`），不消耗重试预算 |
| 回调异常 | 不在回调内部捕获 | 默认 ack、计 `request_failed` 与 `request_dropped`，调用 `on_request_dropped`、发送 `REQUEST_DROPPED` 后继续；`SyntaxMismatch` 直接抛出、worker 退出；`callback_exceptions_fatal=True` 时再抛出、worker 退出 |
| robots.txt 拒绝 | — | ack（不重试），计 `request_robotstxt_forbidden`，记 INFO 日志；`meta={"robotstxt_bypass": True}` 可跳过检查 |
| `IgnoreRequest` | — | ack，计 `request_ignored` |
| `CloseSpider` | — | ack，优雅关闭 |

`errback` 收到 `RequestFailure(request, exception, response, retries)`，可以 yield 新的 `Request` / `Item`。每次失败尝试都会发送 `REQUEST_FAILED` 信号；是否进入 `on_request_dropped` 由上表右列决定。

### 任务

| 失败来源 | 行为 |
| --- | --- |
| `start_requests` 任意异常（`CloseSpider` / `IgnoreRequest` 除外） | `on_task_error` → `TASK_FAILED` → 未超限则 `nack` 延迟重投并计 `task_retried`；超限则 `ack`、计 `task_dropped`，调用 `on_task_dropped` 并发送 `TASK_DROPPED` |
| `start_requests` 抛租约丢失异常 | 回收会话后原样重投，不消耗重试预算 |
| `IgnoreRequest` | ack，`task_ignored` |
| `CloseSpider` | ack，优雅关闭 |

task 的重试次数记录在 `Task.retries`；`max_retries` 覆盖设置。没有 `task_failed` 计数器，失败尝试只通过 `TASK_FAILED` 信号与日志观测。

## 进程崩溃与优雅关闭

| 情况 | 行为 |
| --- | --- |
| `process` 模式 worker 进程非零退出 | 若该 worker 的重启次数小于 `worker_restart_limit`（默认 `1`）：立即把它遗留的在途条目重新入队，并按原序号重启该 worker |
| 重启次数达到上限 | 停止其余 worker，运行结束后抛出 `WorkerError` |
| 主线程收到 `SIGINT` / `SIGTERM` / `SIGBREAK` | 置停止事件，关闭原因 `"shutdown"`；worker 退出前把在途 claim 全部 `nack` 回队列 |
| 在子线程中运行 `run_async()` | 不安装信号处理器（仅主线程可安装），停止需由调用方自行驱动 |

在途条目回收不依赖 `inflight_timeout`：引擎观测到崩溃会立刻按 owner 标识回收，超时机制只作为兜底。因此 at-least-once 语义下，崩溃前已处理但未 `ack` 的条目会被再次执行。

## 日志

| logger | 典型内容 |
| --- | --- |
| `pcrawl.runtime` | 重试警告、最终丢弃错误、回调异常堆栈、会话打开重试、在途超时回收 |
| `pcrawl.spider.<name>` | `Spider.logger`；请求 crawled/dropped 记录 |
| `pcrawl.session` | 会话租约释放失败 |
| `pcrawl.signals` | 信号处理器异常 |
| `pcrawl.middleware` / `pcrawl.pipeline` | 组件异常 |
| `pcrawl.robots` | robots.txt 获取失败（按放行处理）与解析问题 |
| `pcrawl.engine` | 启动/关闭失败、worker 崩溃重启、worker 句柄清理失败 |

信号处理器、`close_session`、`close_spider` 的异常只记录日志，不改变主流程；`SyntaxMismatch` 例外，它总会穿透隔离层终止运行。`close_spider` 的异常不会覆盖原始运行异常。

## 调试建议

1. 先用 `Spider`（或 `SyncSpider`）在 `inline` + `workers=1` 下复现；
2. 用 `configure_logging` 打开 DEBUG（或 CLI `--loglevel DEBUG`）观察队列与资源日志；
3. 用 `errback` 记录 `RequestFailure`，区分下载失败与回调失败；
4. 资源问题先确认池的 `acquire_mode`、`max_slots` 与 `wait_timeout` 是否符合预期，再看 purser 抛出的具体异常；
5. `process` 模式先确认 Spider、资源类和回调可导入，再看子进程日志中的 PID。
