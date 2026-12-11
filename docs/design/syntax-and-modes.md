# 语法与执行模式

本文定义 pcrawl 的两条正交轴、作者可见的契约，以及内核如何据此收敛调用路径。

## 两条轴

| 轴 | 取值 | 决定什么 | 入口 |
| --- | --- | --- | --- |
| 语法 | `Spider`（异步）/ `SyncSpider`（阻塞） | hook 怎么写、ctx 形态、purser 句柄是否 `await` | 蜘蛛的基类 |
| 模式 | `inline` / `thread` / `process` `+ workers` | worker 放进哪种并发单元、队列是否跨进程、使用哪个 purser 门面 | `CrawlerEngine(..., mode=..., workers=...)` |

两轴完全正交，六格全部合法。语法只由基类决定，模式只由引擎调用点决定；切换模式不需要改业务代码，切换语法才需要。

`inline` 表示 worker 载体是单线程内的协程任务：`workers=1` 即单任务串行，`workers>1` 即单线程内多协程并发。`thread` 是单进程多线程，每个线程一个事件循环；`process` 是多进程，每个子进程一个事件循环。`inline` 描述的是 worker 载体而不是字面线程数——阻塞语法在 `inline` 下经线程池执行 hook，进程内会出现额外的 executor 线程。

### purser 门面矩阵

每个 (语法, 模式) 组合只接受一个门面，Thread 族只服务 `thread`，Process 族只服务 `process`：

| 语法 | inline | thread | process |
| --- | --- | --- | --- |
| `Spider` | `Purser` | `ThreadPurser` | `ProcessPurser` |
| `SyncSpider` | `SyncPurser` | `SyncThreadPurser` | `SyncProcessPurser` |

`inline` / `thread` 模式的 purser 实例由引擎直接交给每个 worker；`process` 模式通过 `PurserHandoff` 让子进程重建句柄。`start_resources` 返回 `None` 表示本次运行不需要资源。

## 作者契约

### hook 形态

所有 hook 必须与蜘蛛语法一致。`Spider` 的合法形态是协程函数或异步生成器；`SyncSpider` 的合法形态是普通函数或生成器函数。

| hook | 签名 | 说明 |
| --- | --- | --- |
| `start_tasks` | `(ctx=None)` | 唯一的种子入口，产出 `Task` |
| `start_requests` | `(task, ctx=None)` | 由 `Task` 产出 `Request` / `Item`，不再支持零参数种子形态 |
| `parse` | `(response, ctx=None)` | 默认回调 |
| `open_spider` | `()` | 运行前一次 |
| `close_spider` | `(reason)` | 运行后一次 |
| `open_session` | `(ctx)` | 每个会话一次 |
| `close_session` | `(ctx, reason)` | 每个会话一次 |
| `session_routes` | `(ctx)` | 会话可服务的路由 |
| `start_resources` | `(*, mode)` | 构建并返回 purser 实例或 `None` |
| `on_task_error` | `(task, exc, ctx)` | 任务失败回调 |
| `on_task_dropped` | `(task, exc, ctx)` | 任务放弃回调 |
| `on_request_dropped` | `(request, failure, ctx)` | 请求放弃回调 |

`ctx` 是唯一可省略的形参：hook 不声明 `ctx`（或 `context`）时框架不传。除此之外不接受其他调用形态——零参数 `start_requests` 种子形态已删除，种子只走 `start_tasks`。

`start_tasks` 在父进程执行一次，拿到的是 seed 上下文：`ctx.session` 与 `ctx.downloader` 均为 `None`，不能使用登录态浏览器。需要会话的任务发现放在 `start_requests(task, ctx)`（在 worker 会话内执行）；"在 worker 内取种子" 的钩子属于后续设计变更，当前不提供。

### ctx

| | `SpiderContext` | `SyncSpiderContext` |
| --- | --- | --- |
| `invalidate` | `await ctx.invalidate(outcome)` | `ctx.invalidate(outcome)` |
| `purser` | 异步门面 | 阻塞门面 |

两个上下文其余字段完全一致（`spider`、`settings`、`session`、`stats`、`signals`、`worker_id`、`runtime`、`downloader`、`user`），由契约测试守卫签名对齐。`invalidate` 只标记会话在本次任务/请求收尾后重建，租约释放由运行时完成。

### 组件

中间件、管道、统计导出器与信号接收器都属于"用户代码"，必须与蜘蛛同语法。引擎通过统一的 `Caller` 调用组件：`Caller` 是唯一的校验点，`async` 蜘蛛遇到同步组件、`sync` 蜘蛛遇到异步组件都抛 `SyntaxMismatch`，不会被静默等待或静默调用。组件在构造期（中间件/管道）或启动期（导出器）先做一次静态校验，运行期再兜底；`SyntaxMismatch` 永远致命，运行时那些"只记日志"的隔离路径会重新抛出它。

### 资源

`start_resources(*, mode)` 由作者构建 purser 并只做 adapter 注册与建池。门面类型必须与 (语法, 模式) 对应，否则引擎抛 `ConfigError`。`purser_mode` 设置已退役：无资源需求时返回 `None` 即可。

## 强制机制

双重校验：

1. 类创建期：`__init_subclass__` 通过 `getattr` 解析实际生效的 hook（含继承来的覆写），形态不符立即 `TypeError`；子类覆写 `syntax` 同样 `TypeError`，语法只由 `Spider` / `SyncSpider` 决定。
2. 引擎启动期：重新校验蜘蛛类（防御 monkeypatch / 动态赋值），抛 `ConfigError`。

运行期守卫：`Caller` 在调用任何用户可调用对象前校验语法——回调、errback、组件 hook、导出器、信号接收器双向拦截；`sync` 蜘蛛返回 awaitable 仍抛 `ConfigError`。所有交叉使用都报 `SyntaxMismatch`（`ConfigError` 的子类），不会被重试、降级或仅记日志。

## 执行语义

| 场景 | 异步语法 | 阻塞语法 |
| --- | --- | --- |
| `inline` 模式 hook | 直接在引擎 loop 上 `await` | `asyncio.to_thread` 离开 loop；生成器结果按项取回 |
| `thread` 模式 hook | 在 worker 线程自己的 loop 上 `await` | 在 worker 线程上直接执行 |
| `process` 模式 hook | 在子进程 loop 上 `await` | 在子进程主线程上直接执行 |

队列、限速器、租约回收（at-least-once、owner 标签、崩溃即回收）保持 0.3/0.4 的既有语义不变。

## 内核收敛

本契约删除以下兼容层：

- `utils.maybe_await` 与 `iter_results` 的隐式 await；
- `accepts_no_required_args`、`accepts_positional_count`、`_positional_signature` 等签名嗅探（保留唯一一层 `ctx` 参数嗅探）；
- 零参数 `start_requests` 种子路径与 `_uses_seeded_requests` / `_validate_seed_mix`；
- 引擎按蜘蛛类解析 `execution_mode` 的路径；
- `purser_mode` 设置与 `--purser` 选项。

队列（Memory / SharedMemory）与限速器（InLoop / Thread / Process）的多实现保留，它们由模式驱动、接口已统一，属于后续独立重构。

## 公共 API 变更

破坏性变更，0.4.0 起生效，不保留别名：

- 新增：`SyncSpider`、`SyncSpiderContext`、`CrawlerEngine(mode=...)`、CLI `--mode`。
- 移除：`AsyncSpider`、`MultiThreadSpider`、`MultiProcessSpider`、`Spider.execution_mode`、`purser_mode`、`--purser`、零参数 `start_requests`。
- 语义修正：`mode` 的取值统一为 `inline` / `thread` / `process`，与语法轴 `async` / `sync` 不再撞词。

## 验收标准

1. 2 语法 × 3 模式参数化矩阵测试全部通过（含 `workers>1`）。
2. `SpiderContext` / `SyncSpiderContext` 契约测试一一对应。
3. 负路径：类创建期混用、引擎启动期混用、组件语法不符、回调 / errback / 信号 / 导出器双向混用均报 `SyntaxMismatch`；`sync` 回调返回 awaitable 报 `ConfigError`。
4. `thread` 模式在 Thread 族门面下的崩溃回收测试通过。
5. mypy strict、ruff、`pytest --cov-fail-under=85`、`mkdocs build --strict` 全绿。

## 已知风险

`thread` 模式改用 Thread 族后，purser 调度器与爬虫同进程，资源账本不再跨进程隔离。worker 线程的崩溃仍由运行时的租约回收与队列 owner 机制处理，但整进程崩溃会同时丢失账本。迁移说明中需明确这一点；如需账本隔离，使用 `process` 模式。
