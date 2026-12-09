# 整体架构

pcrawl 是一个单包运行时：引擎负责生命周期，worker 负责调度，Spider 只描述“任务从哪来、请求怎么发、结果怎么处理”。

## 分层

```mermaid
flowchart TD
    CLI[pcrawl CLI] --> E[CrawlerEngine]
    API[Python API] --> E
    E --> ST[Settings]
    E --> RB[Resource Backend]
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
| Resource Backend | 租约获取/续租/归还 | 账号/browser 的具体用法 |

## 启动阶段

```mermaid
sequenceDiagram
    participant E as Engine
    participant R as Resource Backend
    participant Q as Queues
    participant W as Workers
    E->>E: 合并 Settings、解析 execution_mode、validate
    E->>E: start_resources(purser_runtime)
    E->>R: 注册 adapter、创建池、导入记录
    E->>R: 启动 embedded Purser 或 LocalScheduler
    E->>E: open_spider()
    E->>Q: 打开任务/请求队列
    E->>Q: start_tasks / 无参 start_requests 预填
    E->>W: 启动 runtime（协程/线程/进程）
```

关键顺序：

1. 资源先于队列和 worker；
2. `open_spider` 在资源就绪后、worker 启动前；
3. `start_tasks` 在 seed 会话中执行，结束后释放 seed 租约；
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
    ├── open_session: Spider.open_session 中 session.acquire(...)、按需启动心跳
    ├── _run_session:
    │   ├── claim task → start_requests → consume
    │   └── claim request → 请求级租约（覆盖下载 + callback/errback + consume）→ 下载 → parse → consume
    └── close_session: Spider.close_session → release_all
```

会话级租约由 Spider 在 `open_session` 中显式获取，请求级租约在单次请求的完整处理期间持有：下载、callback / errback、yield 结果处理（含 Pipeline）。live `LeaseHandle` 挂在 ctx 上供各钩子使用，`request.meta` 只保留 JSON 安全快照。`session.user` 是 worker 本地状态，用于放客户端、浏览器上下文等不可序列化对象。

## 模式差异

| 方面 | inline | async | thread | process |
| --- | --- | --- | --- | --- |
| runtime 数 | 1 | `workers` 个协程 | `workers` 个线程 | `workers` 个进程 |
| Spider 实例 | 共享 1 个 | 共享 1 个 | 每线程独立 | 每进程独立 |
| 资源后端 | embedded | embedded | local | local |
| 队列 | 进程内 | 进程内 | 进程内/Redis | 共享内存/Redis |
| 统计 | 共享 | 共享 | 共享 | 子进程结束合并 |
| 信号 | 共享 | 共享 | 共享 | 子进程默认不回调父进程处理器 |

`open_spider` / `close_spider` 只在父进程调用一次；`open_session` / `close_session` 按 worker 会话调用。

`thread` / `process` 采用 worker 级隔离：每个 `WorkerRuntime` 拥有独立 Spider、session、下载器和组件 manager，队列、统计和信号共享。一个 task 派生出的 request 可以被任意 worker claim，不保证留在同一 worker。内存请求队列在 claim 到请求后，会把绑定到其他 Spider 的 callback/errback 转成方法名，交给执行 worker 解析；因此回调应使用 Spider 方法、方法名字符串或模块级函数。

## 进程模式

```mermaid
flowchart LR
    P[Parent Engine] -->|LocalScheduler| S[(purser scheduler)]
    P -->|spawn| W1[worker 0]
    P -->|spawn| W2[worker N]
    W1 -->|IPC acquire/release| S
    W2 -->|IPC acquire/release| S
    W1 --> Q[(shared queue)]
    W2 --> Q
    Q -->|stats snapshot| P
```

- 父进程拥有 `LocalScheduler` 和队列；
- 子进程通过 `SchedulerAddress` 连接，不创建自己的 scheduler；
- 资源类通过 `module:qualname` 注册，子进程 `load_object` 恢复；
- 父进程等待子进程，超时后终止；异常退出按 `worker_restart_limit` 重启，耗尽后抛 `WorkerError`；
- 统计按 `process_stats_interval` 增量上报，退出时再合并剩余部分。

## 设计约束

- **模式由类决定**：`execution_mode` 不是配置项，避免“类一种、配置另一种”。
- **模式适配收进 `PurserRuntime`**：Spider 只写 purser 原生 API，embedded/local 的差异由门面在运行期选择。
- **资源对象归用户**：框架只托管租约，账号、浏览器、代理客户端由 Spider 创建和关闭。
- **队列只做存储**：重试次数、延迟、优先级调整由 runtime 决定，队列只执行 claim/ack/nack。
- **无资源可运行**：没有池时 `auto` 解析为 `off`，不导入 purser。

## 源码入口

| 文件 | 内容 |
| --- | --- |
| `pcrawl/engine.py` | 生命周期、模式解析、进程 supervisor |
| `pcrawl/runtime.py` | claim、重试、会话、回调 |
| `pcrawl/resources.py` | 资源门面、后端选择、租约视图 |
| `pcrawl/queue.py` | 内存/共享内存/Redis 队列 |
| `pcrawl/spider.py` | Spider 基类与上下文 |
| `pcrawl/spiderloader.py` | `SPIDER_MODULES` 扫描与 name 注册表 |
| `pcrawl/settings.py` | 分层配置与别名 |
| `pcrawl/default_settings.py` | 全部配置项的权威默认值 |
| `pcrawl/project.py` | `pcrawl.cfg` 向上查找与 `sys.path` 注入 |
| `pcrawl/commands.py` | `startproject` / `genspider` / `crawl` / `list` / `settings` |
| `pcrawl/cli.py` | argparse 入口与子命令分发 |
| `pcrawl/log.py` | `configure_logging`、handler、统计日志 |
| `pcrawl/logformatter.py` | 请求 crawled/dropped 日志格式 |
