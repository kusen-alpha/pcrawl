# 整体架构

pcrawl 是一个单包运行时：引擎负责生命周期，worker 负责调度，Spider 只描述“任务从哪来、请求怎么发、结果怎么处理”。

## 分层

```mermaid
flowchart TD
    CLI[pcrawl CLI] --> E[CrawlerEngine]
    API[Python API] --> E
    E --> ST[Settings]
    E --> RB[purser 实例]
    E --> TQ[Task Queue]
    E --> RQ[Request Queue]
    E --> SUP[Supervisor / Runtime 调度]
    SUP --> W1[WorkerRuntime]
    SUP --> W2[WorkerRuntime N]
    W1 --> DL[HttpDownloader + Middlewares]
    W1 --> SP[Spider Hooks]
    W1 --> PL[Pipelines]
    W1 --> SS[WorkerSession + Leases]
```

| 层 | 职责 | 不负责 |
| --- | --- | --- |
| `CrawlerEngine` | 设置合并、模式解析、资源/队列生命周期、worker 调度、统计汇总 | 业务解析、具体资源协议 |
| `WorkerRuntime` | claim、重试、会话、组件调用、回调分发 | 队列实现、资源池实现 |
| `Spider` | 生成 task、构造 request、解析响应、会话钩子 | 调度、租约生命周期 |
| Queue | 存储与 claim/ack/nack | 业务重试策略 |
| purser（资源会话） | 租约获取/续租/归还、池管理 | 账号/browser 的具体用法 |

## 启动阶段

```mermaid
sequenceDiagram
    participant E as Engine
    participant P as purser
    participant Q as Queues
    participant W as Workers
    E->>E: 合并 Settings、解析 mode / syntax、validate
    E->>E: start_resources(*, mode) → 门面或 None
    E->>P: 按 (语法, 模式) 矩阵校验门面并启动
    E->>E: open_spider()
    E->>Q: 打开任务/请求队列
    E->>Q: start_tasks 流式灌入 Task
    E->>W: 启动 runtime（协程/线程/进程）
```

关键顺序：

1. 资源先于队列和 worker；
2. `open_spider` 在资源就绪后、worker 启动前；
3. `start_tasks` 在无会话的 seed 上下文中执行（`ctx.session` 为 `None`）；
4. 队列打开后才开始 claim。

## 双队列调度

worker 在 task 队列和 request 队列之间轮转，避免“任务生成请求”阶段饿死已有请求：

```mermaid
flowchart LR
    TQ[(Task)] -->|claim| R[Runtime]
    RQ[(Request)] -->|claim| R
    R -->|Task| SR[start_requests]
    SR -->|Request/Item/Task| OUT[入队或处理]
    R -->|Request| DL[下载 + parse]
    DL -->|Request/Item/Task| OUT
```

- task 是业务单元，request 是 HTTP 单元；
- task 的 `start_requests` 与 request 的 `parse` 都可以继续产出 task/request/item；
- 两个队列都支持 `fifo` / `priority`，重试通过 `nack(delay)` 回到队列。

## 会话模型

每个 worker 反复“开会话 → 处理若干条目 → 关会话”：

```text
WorkerRuntime.run
└── while 未停止:
    ├── 队列为空? → 退出或 keep_alive
    ├── open_session: Spider.open_session(ctx) 用 purser 原生池 acquire
    ├── _run_session:
    │   ├── claim task → start_requests → consume
    │   └── claim request → 下载 → parse → consume
    └── close_session: Spider.close_session → release_all
```

会话租约由 Spider 在 `open_session(ctx)` 中通过 `await ctx.purser.get_pool(name)`（阻塞门面用 `ctx.purser.pool(name)`）获取并存入 `ctx.session.leases`，会话结束时框架统一 `release`；请求本身不携带资源，下载、callback / errback、yield 结果处理都在同一会话内完成。`ctx.session.user` 是 worker 本地状态，用于放客户端、浏览器上下文等不可序列化对象。

## 语法与模式

语法由基类决定（`Spider` = `async`，`SyncSpider` = `sync`），模式由 `CrawlerEngine(mode=...)` 决定，两轴正交：

| 方面 | inline | thread | process |
| --- | --- | --- | --- |
| runtime 载体 | 单事件循环内 `workers` 个协程 | `workers` 个 OS 线程 | `workers` 个长驻子进程 |
| Spider 实例 | 共享 1 个 | 每线程独立 | 每进程独立 |
| 异步钩子执行 | 引擎 loop 上 `await` | worker 线程自己的 loop | 子进程 loop |
| 阻塞钩子执行 | `asyncio.to_thread` 离开 loop | worker 线程直接执行 | 子进程主线程直接执行 |
| `ctx.purser` | 返回的 `Purser` / `SyncPurser` | 返回的 `ThreadPurser` / `SyncThreadPurser`（同进程） | `ProcessPurser.worker` / `SyncProcessPurser.worker` 句柄 |
| 队列 | 进程内 | 进程内 | 共享内存 |
| 在途恢复 | 不适用 | 不适用 | owner 回收 + `INFLIGHT_TIMEOUT` 兜底 |
| 统计 | 共享 | 共享 | 按 `process_stats_interval` 上报，结束合并 |
| 信号 | 共享 | 共享 | 子进程默认不回调父进程处理器 |

`open_spider` / `close_spider` 只在父进程调用一次；`open_session` / `close_session` 按 worker 会话调用。

`thread` / `process` 采用 worker 级隔离：每个 `WorkerRuntime` 拥有独立 Spider、session、下载器和组件 manager，队列、统计和信号共享。一个 task 派生出的 request 可以被任意 worker claim，不保证留在同一 worker。内存请求队列在 claim 到请求后，会把绑定到其他 Spider 的 callback/errback 转成方法名，交给执行 worker 解析；因此回调应使用 Spider 方法、方法名字符串或模块级函数。

## 进程模式

```mermaid
flowchart LR
    P[Parent Engine] -->|ProcessPurser| S[(purser scheduler)]
    P -->|spawn| W1[worker 0]
    P -->|spawn| W2[worker N]
    W1 -->|IPC acquire/release| S
    W2 -->|IPC acquire/release| S
    W1 --> Q[(shared queue)]
    W2 --> Q
    Q -->|stats snapshot| P
```

- 父进程拥有 `ProcessPurser`（内含本地调度进程）和共享内存队列；
- 子进程通过对应的 `worker(address)` 入口连接（父对象为 `ProcessPurser` 用 `ProcessPurser.worker`，为 `SyncProcessPurser` 用 `SyncProcessPurser.worker`），不创建自己的 scheduler；
- 资源类通过 `module:qualname` 注册，子进程 `load_object` 恢复；
- 父进程等待子进程，超时后终止；异常退出时先按 worker 身份立即回收其未 ack 的领取（claim），再按 `worker_restart_limit`（默认 `1`）重启，超过上限抛 `WorkerError`；
- 存活 worker 按 `INFLIGHT_TIMEOUT / 3` 发送心跳延长期限；心跳缺失超过 `INFLIGHT_TIMEOUT`（默认 `300` 秒）的条目由队列例行检查重新入队，覆盖“未知死亡”场景；
- 收到 `SIGINT` / `SIGTERM` / `SIGBREAK` 时停止领取并对在途条目显式 `nack`，`close_spider` 的 reason 为 `"shutdown"`；
- 统计按 `process_stats_interval` 增量上报，退出时再合并剩余部分。

## 设计约束

- **语法由基类、模式由调用点**：`Spider.execution_mode`、`MODE` 设置与 `--purser` 都已删除，避免“类一种、配置另一种”或“调用点一种、配置另一种”。
- **门面每格唯一**：`start_resources(*, mode)` 的返回值必须匹配 (语法, 模式) 矩阵；跨进程时 pcrawl 不做二次封装，worker 直接使用官方 `worker(...)` 句柄。
- **资源对象归用户**：框架只托管 purser 实例与租约释放，账号、浏览器、代理客户端由 Spider 创建和关闭。
- **队列只做存储**：重试次数、延迟、优先级调整由 runtime 决定，队列只执行 claim/ack/nack。
- **无资源可运行**：不实现 `start_resources` 或返回 `None` 时不启动 purser，也不导入它。

## 源码入口

| 文件 | 内容 |
| --- | --- |
| `pcrawl/engine.py` | 生命周期、模式解析、进程 supervisor、统计采样与导出 |
| `pcrawl/runtime.py` | claim、重试、会话、回调、心跳与在途 nack |
| `pcrawl/queue.py` | 内存队列与 `Manager` 共享内存队列（含在途表、心跳期限、按 owner 回收） |
| `pcrawl/throttle.py` | 按域名限速协调，三种执行模式共享同一份状态 |
| `pcrawl/cookies.py` | 会话级 `CookieJar` |
| `pcrawl/robots.py` | `robots.txt` 缓存与判定 |
| `pcrawl/spider.py` | Spider 基类与上下文 |
| `pcrawl/spiderloader.py` | `SPIDER_MODULES` 扫描与 name 注册表 |
| `pcrawl/settings.py` | 分层配置与别名 |
| `pcrawl/default_settings.py` | 全部配置项的权威默认值 |
| `pcrawl/project.py` | `pcrawl.cfg` 向上查找与 `sys.path` 注入 |
| `pcrawl/commands.py` | `startproject` / `genspider` / `crawl` / `list` / `settings` |
| `pcrawl/cli.py` | argparse 入口与子命令分发 |
| `pcrawl/log.py` | `configure_logging`、handler、统计日志 |
| `pcrawl/logformatter.py` | 请求 crawled/dropped 日志格式 |
