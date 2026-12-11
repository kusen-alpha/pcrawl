# 执行模式

执行模式与蜘蛛语法是两条正交的轴：语法由基类决定，模式由引擎调用点决定。

| 语法 | 基类 | hook 写法 | ctx |
| --- | --- | --- | --- |
| 异步 | `Spider` | `async def` / 异步生成器 | `SpiderContext`，`await ctx.invalidate(...)` |
| 阻塞 | `SyncSpider` | `def` / 生成器 | `SyncSpiderContext`，`ctx.invalidate(...)` |

| 模式 | 并发单位 | 队列 |
| --- | --- | --- |
| `inline` | 单事件循环内 `workers` 个 runtime 协程 | 进程内 `MemoryTaskQueue` / `MemoryRequestQueue` |
| `thread` | `workers` 个 OS 线程，每线程独立事件循环 | 进程内队列，线程间共享 |
| `process` | `workers` 个长驻子进程 + supervisor | `multiprocessing.Manager` 共享内存队列 |

`inline` 的 `workers=1` 是最小形态；`workers>1` 在同一个事件循环里并发多个 runtime。`inline` 描述 worker 载体而不是线程数：阻塞语法在 `inline` 下通过 `asyncio.to_thread` 离开事件循环。任一 worker 抛出未处理异常时，引擎置停止标志、等其余 worker 优雅收尾后重新抛出首个异常。

```python
from pcrawl import CrawlerEngine, Spider

engine = CrawlerEngine(MySpider, mode="inline")          # 单协程
engine = CrawlerEngine(MySpider, {"WORKERS": 8})         # 8 个协程
engine = CrawlerEngine(MySpider, mode="thread", settings={"WORKERS": 4})
engine = CrawlerEngine(MySpider, mode="process", settings={"WORKERS": 4})
```

`mode` 是 `CrawlerEngine` 的参数，也是 CLI `--mode` 的取值；`Settings` 中的 `MODE` / `PCRAWL_MODE` 会被拒绝。`WORKERS` 只决定数量，不决定拓扑。

## 语法与模式的组合

用户代码形态只由语法决定，切换模式不需要改业务代码：

```python
from pcrawl import Item, Spider, SyncSpider, Task


class PageSpider(Spider):
    async def start_tasks(self, ctx=None):
        yield Task(payload={"page": 1})

    async def start_requests(self, task, ctx=None):
        yield Item(page=task.payload["page"])


class BlockingSpider(SyncSpider):
    def start_tasks(self, ctx=None):
        yield Task(payload={"page": 1})

    def start_requests(self, task, ctx=None):
        yield Item(page=task.payload["page"])
```

两者都能在 `inline` / `thread` / `process` 下运行。组件（中间件、Pipeline、统计导出器、信号接收器）跟随蜘蛛语法：异步蜘蛛的组件用 `async def`，阻塞蜘蛛的组件用 `def`；框架自带的 `FeedPipeline` 是同步实现，异步调用方会直接接受它的普通返回值。

## 资源与 purser 门面

`start_resources(*, mode)` 返回的 purser 门面必须与 (语法, 模式) 对应，否则构造运行期抛 `ConfigError`：

| 语法 | inline | thread | process |
| --- | --- | --- | --- |
| `Spider` | `Purser` | `ThreadPurser` | `ProcessPurser` |
| `SyncSpider` | `SyncPurser` | `SyncThreadPurser` | `SyncProcessPurser` |

不需要资源时返回 `None`。`inline` / `thread` 的门面直接交给每个 worker；`process` 模式通过 purser 调度器地址让子进程重建句柄。门面内的池访问同样随语法：异步门面 `await purser.get_pool(name)`，阻塞门面 `purser.pool(name)`。

## thread

- 启动 `workers` 个 OS 线程，每个线程运行自己的事件循环。
- 每个线程在启动时创建自己的 Spider 实例；Spider 属性是 worker 本地状态，跨会话/任务保留但不会跨线程共享。`ctx.session.user` 是会话本地状态。
- `open_spider` / `close_spider` / `start_tasks` 在父实例执行一次；`open_session`、`start_requests(task, ctx)`、`parse` 和组件使用执行 worker 的实例。
- 绑定方法回调会在 claim 时重绑定到执行 worker；跨 worker 的回调优先使用 Spider 方法名、模块级函数或字符串，避免 lambda/闭包捕获原 worker 状态。
- 阻塞语法（`SyncSpider`）的钩子在该 worker 的独立线程里执行，不占用它的事件循环；同一 worker 仍按顺序处理任务。
- 任一 worker 抛出未处理异常时，引擎先置停止标志让其余 worker 有序退出，再重新抛出首个异常，不会留下后台线程继续领取条目。
- purser 门面与爬虫同进程：资源账本不再跨进程隔离，适合需要复用同一内存对象、但不想多进程序列化成本的场景。

## process

- 启动 `workers` 个长驻子进程，父进程只做 supervisor 与统计汇总。
- 每个子进程创建自己的 Spider 实例；`open_spider` / `close_spider` 只在父实例执行一次，worker 初始化放 `open_session`。
- 与 thread 一样采用 worker 级隔离；一个 Task 派生出的 Request 可以落到其他进程。
- 任务与请求队列是父进程用 `multiprocessing.Manager` 创建的共享内存队列（`SharedMemoryTaskQueue` / `SharedMemoryRequestQueue`），领取、ack、nack、心跳都跨进程生效；不依赖外部服务，也不支持跨机器分发。
- 已领取条目带 `inflight_timeout` 截止时间（默认 `300.0` 秒），执行中的 worker 按 `max(0.05, inflight_timeout / 3)` 周期心跳续期；未续期且未 ack 的条目会被重新入队。
- supervisor 检测到 worker 异常退出后，先按 owner 标记把它名下所有在途条目立即重新入队，再重启进程，因此崩溃恢复不必等待 `inflight_timeout` 到期。
- supervisor 等待进程结束，超过 `shutdown_timeout` 后再给 5 秒宽限，仍未退出才 terminate；异常退出的 worker 按 `worker_restart_limit` 原地重启（默认 `1` 次），耗尽后抛 `WorkerError`，详见 [运维](operations.md)。
- 子进程忽略 `SIGINT`：终端 Ctrl-C 由父进程收敛停止标志、等待子进程优雅退出并回收在途条目，避免子进程先被杀导致条目要等 `inflight_timeout`。

```python
from pcrawl import CrawlerEngine, Spider, Settings


class MyProcessSpider(Spider):
    custom_settings = Settings(
        workers=4,
        inflight_timeout=600.0,
        worker_restart_limit=2,
    )


engine = CrawlerEngine(MyProcessSpider, mode="process")
```

## 如何选择

| 场景 | 建议 |
| --- | --- |
| 抓取逻辑简单、想快速验证 | `inline` + `workers=1` |
| I/O 密集、回调全 async | `inline` 或 `thread`，调 `workers` |
| 有重 CPU/解析、但不便多进程 | `thread` |
| 需要进程隔离、单机多核扩展 | `process`，调 `workers` |
| 只做普通 HTTP、不用资源 | 任意模式；`start_resources` 不实现或返回 `None` |

## 种子：start_tasks 与 start_requests

种子只有一个入口：`start_tasks`。它流式产出 `Task`，由 worker 认领后调用该任务自己的 `start_requests(task, ctx)`：

| 写法 | 入口 | 运行位置 | 产出 |
| --- | --- | --- | --- |
| `start_urls`（基类默认） | 基类 `start_tasks` → `Task(payload={"url": ...})` | 父实例流式生产 | 每个 task 走 worker 上的 `start_requests(task, ctx)` |
| 自定义 `start_tasks(ctx)` | 引擎后台流式生产 | 父实例 | 只能 yield `Task`，由 worker 认领后调用 `start_requests(task, ctx)` |

要点：

- 零参数 `start_requests()` 种子形态已删除；覆盖 `start_tasks` 后 `start_urls` 不再被消费，避免重复播种。
- `start_tasks` 是流式生成器，边产出边入队；`task_seed_high_watermark > 0` 时队列达到高水位会暂停生产（每 32 条检查一次），`0` 关闭背压。
- `start_tasks` 抛出的异常会中断运行并以 `close_reason="error"` 上抛；`start_tasks` 产出的 `Request` / `Item` 属于类型错误（`TypeError`）。
- `start_requests` 是每个任务的展开：可以 yield `Request`、`Item`，也可以 yield 新的 `Task`。

## 配置不能覆盖模式

`Settings(mode="thread")`、`MODE` 环境键或 CLI 参数都不能覆盖执行模式：模式只来自 `CrawlerEngine(mode=...)` 与 `--mode`。写入 `MODE` / `PCRAWL_MODE` 会抛 `ConfigError`，避免“调用点说一种、配置说另一种”的不一致。

## 优雅退出

- 引擎只在主线程安装 `SIGINT` / `SIGTERM` / `SIGBREAK`（Windows 用 `SIGBREAK`）处理器；非主线程启动时不安装，需由调用方通过停止事件结束运行。
- 收到信号后停止领取新条目，`close_reason` 记为 `shutdown`；process 模式还会给子进程留出 `shutdown_timeout` 收敛，超时后 terminate。
- runtime 退出前把本 worker 已领取但未完成的 Task / Request 显式 nack 回队列，不必等 `inflight_timeout` 到期；`thread` / `process` 崩溃属于异常退出，其条目由心跳超时或 supervisor 的 owner 回收处理。
