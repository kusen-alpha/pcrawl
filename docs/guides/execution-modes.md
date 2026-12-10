# 执行模式

执行模式由 Spider 类唯一决定，`Settings` 和 CLI 都不能覆盖。

| Spider 类 | mode | 并发单位 | `start_resources` 返回 |
| --- | --- | --- | --- |
| `Spider` | `inline` | 单个 runtime，单事件循环顺序执行 | `EmbeddedPurser` |
| `AsyncSpider` | `async` | 单事件循环 + `workers` 个 runtime 协程 | `EmbeddedPurser` |
| `MultiThreadSpider` | `thread` | `workers` 个 OS 线程，每线程独立事件循环 | `ProcessPurser` / `SyncProcessPurser` |
| `MultiProcessSpider` | `process` | `workers` 个长驻子进程 + supervisor | `ProcessPurser` / `SyncProcessPurser` |

```python
from pcrawl import AsyncSpider, MultiThreadSpider


class MyAsyncSpider(AsyncSpider):
    custom_settings = {"WORKERS": 8}


class MyThreadSpider(MultiThreadSpider):
    custom_settings = {"WORKERS": 4}
```

切换模式只需换基类；`start_resources`、`open_session`、中间件和 Pipeline 写法不变。若用多继承复用逻辑，模式基类必须放在最左侧（如 `class P(MultiProcessSpider, Base)`），否则会继承到 `Base` 的模式。

`start_resources` 返回的 purser 必须与模式匹配：`inline` / `async` 用 `EmbeddedPurser`，`thread` / `process` 用 `ProcessPurser` 或 `SyncProcessPurser`。`purser_mode` 默认 `auto`（只校验返回值类型），对 `thread` / `process` 显式指定 `purser_mode="embedded"` 会在构造引擎时抛 `ConfigError`。

队列由模式决定，不由配置决定：`inline` / `async` / `thread` 用进程内的 `MemoryTaskQueue` / `MemoryRequestQueue`，`process` 用 `multiprocessing.Manager` 支撑的共享内存队列。

`thread` / `process` 的隔离边界是 `WorkerRuntime`：每个 worker 拥有独立的 Spider、session、下载器和组件 manager；`TaskQueue`、`RequestQueue`、`Stats`、`SignalManager` 仍然共享。一个 task 派生出的 request 可以被任意 worker claim，不保证留在同一 worker。

## inline

- 一个 `WorkerRuntime`，`workers` 不生效。
- 同步回调可以直接写；阻塞调用会阻塞整个 worker。
- 适合脚本式采集、调试和最小依赖场景。

## async

- 单个事件循环内启动 `workers` 个 `WorkerRuntime` 协程。
- 回调与组件推荐 `async def`；同步函数不会被放进线程池，长时间阻塞会卡住整个事件循环。
- `workers` 不是 HTTP 连接池大小，而是并发 runtime 数。

## thread

- 启动 `workers` 个 OS 线程，每个线程运行自己的事件循环。
- 每个线程在启动时创建自己的 Spider 实例；Spider 属性是 worker 本地状态，跨会话/任务保留但不会跨线程共享。`ctx.session.user` 是会话本地状态。
- `open_spider` / `close_spider` / `start_tasks` / 零参数 `start_requests()` 在父实例执行一次；`open_session`、`start_requests(task, ctx)`、`parse` 和 Pipeline 使用执行 worker 的实例。
- 绑定方法回调会在 claim 时重绑定到执行 worker；跨 worker 的回调优先使用 Spider 方法名、模块级函数或字符串，避免 lambda/闭包捕获原 worker 状态。
- 适合需要复用同一内存对象、但不想多进程序列化成本的场景。

## process

- 启动 `workers` 个长驻子进程，父进程只做 supervisor 与统计汇总。
- 每个子进程创建自己的 Spider 实例；`open_spider` / `close_spider` 只在父实例执行一次，worker 初始化放 `open_session`。
- 与 thread 一样采用 worker 级隔离；一个 Task 派生出的 Request 可以落到其他进程。
- 任务与请求队列是父进程用 `multiprocessing.Manager` 创建的共享内存队列（`SharedMemoryTaskQueue` / `SharedMemoryRequestQueue`），领取、ack、nack、心跳都跨进程生效；不依赖外部服务，也不支持跨机器分发。
- 已领取条目带 `inflight_timeout` 截止时间（默认 `300.0` 秒），执行中的 worker 每 `inflight_timeout / 3`（至少 1 秒）心跳续期；未续期且未 ack 的条目会被重新入队。
- supervisor 检测到 worker 异常退出后，先按 owner 标记把它名下所有在途条目立即重新入队，再重启进程，因此崩溃恢复不必等待 `inflight_timeout` 到期。
- supervisor 等待进程结束，超过 `shutdown_timeout` 后终止；异常退出的 worker 按 `worker_restart_limit` 原地重启（默认 `1` 次），耗尽后抛 `WorkerError`，详见 [运维](operations.md)。

```python
from pcrawl import MultiProcessSpider, Settings


class MyProcessSpider(MultiProcessSpider):
    custom_settings = Settings(
        workers=4,
        inflight_timeout=600.0,
        worker_restart_limit=2,
    )
```

## 如何选择

| 场景 | 建议 |
| --- | --- |
| 抓取逻辑简单、想快速验证 | `Spider` / `AsyncSpider` |
| I/O 密集、回调全 async | `AsyncSpider`，调 `workers` |
| 有重 CPU/解析、但不便多进程 | `MultiThreadSpider` |
| 需要进程隔离、单机多核扩展 | `MultiProcessSpider`，调 `workers` |
| 只做普通 HTTP、不用资源 | 任意模式；`start_resources` 不实现或返回 `None` |

## 种子：start_requests 与 start_tasks

两种写法决定初始工作如何进入队列，与执行模式正交：

| 写法 | 入口 | 运行位置 | 产出 |
| --- | --- | --- | --- |
| 零参数 `start_requests()` 覆盖 | 引擎启动时执行一次 | 父实例（所有模式一致） | 只能 yield `Request` |
| `start_urls`（基类默认） | 基类 `start_tasks` → `Task(payload={"url": ...})` | 父实例流式生产 | 每个 task 走 worker 上的 `start_requests(task, ctx)` |
| 自定义 `start_tasks(ctx)` | 引擎后台流式生产 | 父实例 | 只能 yield `Task`，由 worker 认领后调用 `start_requests(task, ctx)` |

要点：

- 零参数覆盖即“种子钩子”：`start_urls` 和基类 `start_tasks` 不会被消费，避免重复播种；返回的绑定方法回调会在 claim 时重绑定到执行 worker。
- 零参数覆盖与自定义 `start_tasks` 不能同时使用（没有 `Task` 可传），构造引擎时抛 `ConfigError`；需要从外部数据源取任务请改用 `start_requests(task, ctx)`。
- `start_tasks` 是流式生成器，边产出边入队；`task_seed_high_watermark > 0` 时队列达到高水位会暂停生产（每 32 条检查一次），`0` 关闭背压。
- `start_tasks` 抛出的异常会中断运行并以 `close_reason="error"` 上抛；`start_tasks` 产出的 `Request` / `Item` 属于类型错误。

## 配置不能覆盖模式

`Settings(mode="async")`、`MODE` 环境键或 CLI 都不接受执行模式。写入 `MODE` / `PCRAWL_MODE` 会抛 `ConfigError`，避免“类说一种、配置说另一种”的不一致。

## 优雅退出

- 引擎只在主线程安装 `SIGINT` / `SIGTERM` / `SIGBREAK`（Windows 用 `SIGBREAK`）处理器；非主线程启动时不安装，需由调用方通过停止事件结束运行。
- 收到信号后停止领取新条目，`close_reason` 记为 `shutdown`；process 模式还会给子进程留出 `shutdown_timeout` 收敛，超时后 terminate。
- runtime 退出前把本 worker 已领取但未完成的 Task / Request 显式 nack 回队列，不必等 `inflight_timeout` 到期；`thread` / `process` 崩溃属于异常退出，其条目由心跳超时或 supervisor 的 owner 回收处理。
