# 关闭、重试与运维

这一页讲运行期行为：如何启动、如何优雅停止、哪些失败会被重试，以及进程/队列层面的运维边界。

## 启动方式

### CLI

```bash
pcrawl crawl my-spider \
  --settings-module myproject.settings \
  --mode thread \
  --workers 4 \
  -s DOWNLOAD_TIMEOUT=15 \
  --loglevel INFO \
  --json
```

也可以使用模块入口：

```bash
python -m pcrawl crawl my-spider --settings-module myproject.settings
```

### Python

```python
from pcrawl import CrawlerEngine

if __name__ == "__main__":
    engine = CrawlerEngine(
        MySpider,
        settings_module="myproject.settings",
        settings={"workers": 4},
    )
    stats = engine.run()
    print(stats)
```

!!! warning "Windows / spawn 必须加主模块保护"
    `process` 模式（`mp_start_method="spawn"`）会重新导入主模块。启动逻辑必须放在
    `if __name__ == "__main__":` 下，Spider 类必须定义在可导入的模块顶层。
    局部类、闭包中的类无法被子进程重建。

## 优雅关闭

在任意回调、`errback` 或资源钩子里抛 `CloseSpider(reason)`：

```python
from pcrawl import CloseSpider


async def parse(self, response, ctx=None):
    if response.status == 401:
        raise CloseSpider("auth_expired")
    yield Item(url=response.url)
```

也可以向进程发送 `SIGINT` / `SIGTERM`（Windows 上还有 `SIGBREAK`）：引擎在主线程安装处理器，收到后设置停止事件，最终关闭原因记为 `"shutdown"`。

关闭流程：

1. 当前 runtime 记录 `close_reason`，停止领取新工作；
2. `close_session(ctx, reason)` 被调用，会话租约释放；
3. `inline` / `thread` 的所有 runtime 退出，退出前把仍在途的 claim 显式 `nack`；
4. `process` 模式设置共享 stop event，supervisor 等待子进程；
5. 超过 `shutdown_timeout` 仍未退出的子进程被 `terminate()`；
6. 父进程调用一次 `close_spider(reason)`，关闭队列与资源，发送 `SPIDER_CLOSED`，并做最后一次统计导出。

`CloseSpider` 不会抛到调用方；`engine.run()` 会正常返回统计。其他未捕获异常会以 `close_reason="error"` 清理后重新抛出。信号处理器只会在主线程安装；在非主线程里调用 `run_async()` 时由调用方自行处理信号。

## 两种 keep-alive

| 设置 | 作用 |
| --- | --- |
| `KEEP_ALIVE=False`（默认） | 队列为空时 worker 退出 |
| `KEEP_ALIVE=True` | worker 常驻，持续等待新任务，直到收到关闭信号 |
| `IDLE_TIMEOUT` | 已开会话中持续没有可领取条目（空队列或无匹配路由）时，等待多久后结束本次会话 |

`IDLE_TIMEOUT` 不是“空闲多久退出进程”。真正决定空队列行为的是 `KEEP_ALIVE`；常驻 worker 需要配合外部停止信号或 `CloseSpider`。

## 重试语义

### 请求

| 情况 | 行为 |
| --- | --- |
| 下载异常（连接失败、超时等） | 无 errback 时按 `REQUEST_MAX_RETRIES` 重试 |
| 状态码命中 `REQUEST_RETRY_HTTP_CODES` | 同上，优先使用 `Retry-After` |
| 回调抛普通异常 | 默认 ack、计 `request_failed`、记日志并继续（非致命） |
| 回调抛普通异常且 `CALLBACK_EXCEPTIONS_FATAL=True` | ack 后重新抛出，当前 worker 退出 |
| 回调抛 `IgnoreRequest` | ack，计 `request_ignored` |
| 配置了 `errback` | 失败交给 errback，不自动重试 |
| `dont_filter=False` 但命中指纹 | 不入队，计 `request_filtered` |
| 重试次数耗尽 | ack，计 `request_dropped`，触发 `on_request_dropped` 与 `REQUEST_DROPPED` |

请求重试会修改 `Request.retries` 并按 `REQUEST_RETRY_PRIORITY_ADJUST` 调整优先级，延迟通过延迟表排队，不阻塞领取循环。投递语义是 at-least-once：同一请求可能被重复执行，尤其是进程崩溃后在途条目被回收重投时，业务侧需要保证幂等。

### 任务

| 情况 | 行为 |
| --- | --- |
| `start_requests` 抛异常 | `on_task_error` → `TASK_FAILED` → 重试或丢弃 |
| 抛 `IgnoreRequest` | ack，计 `task_ignored` |
| 超过 `TASK_MAX_RETRIES` | ack，计 `task_dropped`，触发 `on_task_dropped` 与 `TASK_DROPPED` |

`on_task_error(task, exc, ctx)` 适合记录失败任务；`on_task_dropped(task, exc, ctx)` / `on_request_dropped(request, failure, ctx)` 适合在最终丢弃时做补偿（告警、写回待重跑表）。钩子自身抛异常只记日志，不影响重试判定。

## 队列运维

| 关注点 | 建议 |
| --- | --- |
| 崩溃恢复 | `process` 模式自动恢复：worker 崩溃时其 in-flight 条目立即重投（按归属标记），替补进程随后启动；超过 `WORKER_RESTART_LIMIT` 才抛 `WorkerError` |
| 在途超时 | `INFLIGHT_TIMEOUT` 要大于单条任务/请求的常见处理时间；worker 心跳会续期，只有在心跳中断时才由超时兜底 |
| 去重 | 指纹默认保留 `REQUEST_DEDUP_TTL=86400` 秒、容量 `REQUEST_DEDUP_CAPACITY=1_000_000`；需要重跑同一批 URL 时使用 `dont_filter=True` 或调整这两个设置 |
| 跨运行持久化 | 队列数据随进程退出释放；需要续跑时把断点写入外部存储，由 `start_tasks()` 下次恢复 |
| 延迟重试 | 延迟表按到期时间提升，领取循环不会被长 `*_RETRY_DELAY` 阻塞 |
| 队列积压 | `size()` 可读，但没有内置背压；`start_tasks` 不要无限生成，按批次投递 |

队列语义与内存模型见 [队列与持久化](queues.md)。

## 导出结果

设置 `FEED_OUTPUT`（或 CLI `-O` / `-o`）后，每个 worker 先把 item 追加写入自己的临时 JSONL 文件，运行结束由父进程合并到目标文件：

- 格式由后缀决定：`.jsonl` / `.json`（JSON 数组）/ `.csv`；`FEED_FORMAT` 可显式覆盖，`.` 以外一律回退 `jsonl`；
- `FEED_APPEND=True`（`-o`）追加；否则（`-O`）覆盖重写，JSON 数组模式下追加要求现有文件本身是数组；
- CSV 以首个可读 item 的字段作为表头，追加时沿用已有表头；嵌套 dict/list 以 JSON 字符串写入；
- 合并发生在 worker 结束、资源关闭之后，即使以 `error` 关闭也会尽量完成；
- `FEED_TEMP_DIR` 是引擎内部的 worker 临时目录，无需手工设置。

## 资源运维

- 资源池参数不经过 `Settings`：在 `start_resources` 里直接 `create_pool(..., wait_timeout=...)`；单次 `acquire` 可用 `AcquireRequest(timeout=...)` 覆盖等待上限。
- 池暂无资源时抛 purser 的 `PoolEmpty` / `PoolExhausted` / `QuotaExceeded` / `NoSuitableResource`，worker 等待 0.5 秒后重试打开会话，最多 `RESOURCE_RETRIES` 次；超过后 worker 退出。若运行结束时队列仍有未完成条目，`run()` 抛 `ResourceUnavailable`，不会误报 `finished`。
- 租约续租由 purser 负责（TTL、心跳、`use_limit` 判定都在池内）；租约丢失抛 `LeaseLost` / `LeaseExpired` / `LeaseRevoked`，worker 回收会话并在当前条目上重试。
- 不想打断当前条目时调用 `ctx.invalidate(outcome)`（异步上下文 `await`，同步上下文直接调用）：当前 task/request 收尾后关闭会话并重新 `open_session`。
- 自定义资源类（adapter 的 `resource_class`）必须可从 `module:qualname` 导入；无法导入时 worker 只记录 warning，该 kind 的租约按基础 `Resource` 还原，此时只保证 `payload` 可用。
- 异步蜘蛛里长阻塞的同步操作应放进 `asyncio.to_thread`，避免阻塞 worker 事件循环；阻塞语法的钩子本来就在线程池或 worker 线程上执行，不受这个约束。
- `start_resources` 返回的门面必须匹配 (语法, 模式) 矩阵，见 [资源会话](resources.md#facade-matrix)。

## 进程 supervisor

`process` 模式下父进程负责：启动子进程、等待、汇总统计、超时终止，以及按 `WORKER_RESTART_LIMIT` 重启异常退出的 worker。

| 场景 | 行为 |
| --- | --- |
| worker 正常退出（`exitcode == 0`） | 不重启，槽位记为空 |
| worker 异常退出且重启次数未耗尽 | 先把该 worker 的在途条目立即重投，再记 warning 日志并原地重启（每个槽位独立计数） |
| worker 异常退出且重启次数耗尽 | 设置停止事件、返回后抛 `WorkerError` |
| 收到 `SIGINT` / `SIGTERM` / `SIGBREAK` | 设置 stop event，等待 `SHUTDOWN_TIMEOUT`，超时 `terminate()` |
| 统计上报 | worker 每 `PROCESS_STATS_INTERVAL` 秒向父进程发送统计增量，父进程合并 |

`WORKER_RESTART_LIMIT=1`（默认）允许每个槽位在崩溃后重启一次；调大可以在抖动环境中多给几次机会。仍建议外部编排兜底：

| 场景 | 方案 |
| --- | --- |
| 单机常驻 | systemd / supervisor，进程退出即拉起 |
| 容器 | Kubernetes Deployment / Docker restart policy |
| 优雅下线 | 发送 `SIGTERM`，引擎会先等待 `SHUTDOWN_TIMEOUT` |

## 故障排查顺序

1. 看最终 stats：`task_dropped` / `request_dropped` 是否集中出现，`domain.<host>.dropped` 是否集中在某个域名；
2. 看 `pcrawl.runtime` 日志的丢弃原因与 `on_task_dropped` / `on_request_dropped` 钩子的记录；
3. 进程模式关注 `worker ... exited with code ...; restarting` 与 `requeued ... owned by crashed worker` 日志；
4. 看 purser 是否有心跳失败、租约获取超时；
5. 检查队列积压与 `INFLIGHT_TIMEOUT` 是否明显小于单条处理时间；
6. 确认 Spider 与资源类可导入、主模块有 `__main__` 保护。
