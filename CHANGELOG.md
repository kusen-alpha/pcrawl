# 更新日志

## 0.4.0

语法与模式拆成两条正交轴，并对齐 purser 0.9 的租约范式。

### 变更（不兼容）

- Spider 基类改为按语法划分：`Spider` 只写异步钩子（`async def`），新增 `SyncSpider` 写阻塞钩子（`def`）。删除 `AsyncSpider` / `MultiThreadSpider` / `MultiProcessSpider`，执行模式不再由 Spider 类决定。
- 执行模式上移为引擎 / CLI 参数：`CrawlerEngine(..., mode="inline" | "thread" | "process")` 与 `pcrawl crawl --mode`，默认 `inline`；`Settings` 中的 `MODE` / `PCRAWL_MODE` 会报 `ConfigError`。
- 删除 `Spider.execution_mode`、`purser_mode` 设置与 `--purser` CLI 参数。`purser_mode` 作为已移除配置键会给出迁移提示。
- `start_tasks(ctx=None)` 成为唯一任务种子入口；删除零参数 `start_requests(self)` 一次性初始请求路径，所有初始工作都必须产出 `Task`。`start_tasks` 在父进程执行一次，拿到的是 seed 上下文（`ctx.session` 与 `ctx.downloader` 均为 `None`）；需要登录态的任务发现放在 `start_requests(task, ctx)`。
- 上下文拆成孪生类型：`SpiderContext`（`await ctx.invalidate(...)`、异步 purser 门面）与 `SyncSpiderContext`（`ctx.invalidate(...)`、阻塞门面），字段完全一致。
- purser 门面按 (语法, 模式) 唯一化：async × inline/thread/process → `Purser` / `ThreadPurser` / `ProcessPurser`；sync × inline/thread/process → `SyncPurser`（`SyncThreadPurser` 也接受）/ `SyncThreadPurser` / `SyncProcessPurser`。不匹配在引擎构造阶段报 `ConfigError`。
- 资源访问统一为 purser 原生语法：异步门面 `await ctx.purser.get_pool(name)`，阻塞门面 `ctx.purser.pool(name)`；`ThreadPurser` 只提供 `get_pool`。
- 同步语法的组件在返回 awaitable 时报 `ConfigError`；引擎不再静默 `await` 同步钩子的返回值。
- 语法校验改为双向且统一：新增 `SyntaxMismatch`（`ConfigError` 子类），`Caller` 成为唯一校验点，回调、errback、中间件、管道、统计导出器、信号处理器双向混用都会报错。组件在构造/启动期先做静态校验，运行期那些原本只记日志的隔离路径（`close_session`、任务失败/放弃钩子、请求丢弃钩子、errback、信号发送、`close_spider`、统计导出）会重新抛出该异常，不再吞掉或重试。
- 删除 `FeedPipeline` 混入用户管道列表的内部实现：feed 写入器是框架自有同步组件，改由 `PipelineManager` 单独持有并直接调用，用户的管道列表只包含作者代码。
- 依赖 `pypurser>=0.9.1`：`RemoteLease` 的 `renew()` / `release()` 改为 `async`；`use_limit=N` 允许完整完成 N 次使用。
- 异步门面的 `register_adapter()` / `create_pool()` / `ensure_pool()` / `get_pool()` / `pool()` 全部为协程，异步路径需 `await`；`open_worker_purser` 相应改为 `async`。
- 同步 worker（`SyncProcessPurser`）拿到的租约是 `SyncRemoteLease`，`renew()` / `release()` / `with` 均为阻塞调用；异步 worker（`ProcessPurser`）拿到可 `await` 的 `RemoteLease`。租约语法始终与钩子范式一致。
- 租约生命周期完整对齐钩子范式：`mark_used()` / `expired()` / `renew()` / `release()` / `ban()` 在异步钩子里全部 `await`，同步钩子里全部直接调用；属性读写保持同步。
- `ctx.invalidate(outcome)` 在异步上下文改为协程，需写成 `await ctx.invalidate(...)`；`ctx.session.invalidate(...)` 同样跟随语法。
- 删除 `WorkerSession.release(name, outcome=...)`：提前归还直接对租约调用 `await lease.release(...)`（同步钩子里 `lease.release(...)`），`release()` 幂等。
- `USER_AGENT` 默认值改为 `pcrawl/0.4`。

### 新增

- `SyncSpider` 与 `SyncSpiderContext`：阻塞钩子 + 阻塞 purser 门面的完整一条链；`inline` 模式下阻塞钩子经 `asyncio.to_thread` 执行，不阻塞事件循环。
- `Caller` 统一调用用户代码：按语法选择同步调用或 `await`，`inline` + sync 时把阻塞钩子与同步迭代器挪到 worker 线程；`Caller.ensure()` 拒绝反语法的可调用对象。
- 双保险校验：钩子语法在类创建时（`__init_subclass__` 解析含继承的 hook 并抛 `TypeError`，同时拒绝子类覆写 `syntax`）与引擎构造时（`ConfigError`）各校验一次；中间件、管道、导出器、信号处理器另在构造/启动期校验（`SyntaxMismatch`）。
- `CrawlerEngine` 新增 `mode` 参数与 `mode` / `syntax` 属性；CLI 新增 `--mode {inline,thread,process}`，`--workers` 在三种模式下统一生效。
- `CrawlerEngine` 新增 `spider_args`：Python 脚本可向 Spider 构造传参（等价 Scrapy 的 `CrawlerProcess.crawl(MySpider, **kwargs)`），参数写入实例属性，父实例与每个 thread/process worker 实例共用同一份；传入 Spider 实例时再给 `spider_args` 报 `ConfigError`。
- CLI `crawl` 支持 Scrapy 风格的 `-a NAME=VALUE`（可重复，值按 `-s` 的字面量规则解析）；新增 `pcrawl.cmdline.execute`，在 Python 脚本中执行完整 CLI 并抛出带退出码的 `SystemExit`。
- `LeaseLimitReached` 纳入会话管理：引擎以 `QUOTA_EXHAUSTED` 回收会话，当前条目重新排队且不消耗重试预算；`open_session` 阶段触顶按容量不足重试。
- `lease.ban(reason=...)` 一步完成“BANNED 归还 + 资源退役 + 撤销同资源其他租约”，替代手拼 `release(...)` + `pool.admin.ban(...)`；幂等，可配合 `await ctx.invalidate(...)` 换资源。
- `await lease.mark_used()` 的用量到顶用法：`use_limit=N` 的第 N 次使用成功，第 N+1 次调用才抛 `LeaseLimitReached` 触发换资源。
- Task 级去重：`TASK_DEDUP_TTL`（默认 `0`，关闭）与 `TASK_DEDUP_CAPACITY`（默认 1,000,000）；指纹为 `route + 规范化 payload`，`Task(dont_filter=True)` 跳过判重，`nack` 与崩溃恢复重投不重新判重，被过滤任务计 `task_filtered`；process 模式指纹表随 `Manager` 共享。
- process 模式信号回传：worker 内产生的 `WORKER_*`、`SESSION_*`、`TASK_*`、`REQUEST_*`、`ITEM_SCRAPED` 经上报通道以可序列化摘要回传父进程，由父进程 `SignalManager` 统一派发；回传尽力而为，不作为可靠审计。
- `Request.callback` / `errback` 支持 `functools.partial`：thread 模式在 claim 后重绑定，process 模式序列化为 partial 描述；lambda、局部函数与可调用对象在构造/入队时校验并报 `ConfigError`。
- `Request.follow()` 默认继承全部请求字段（`headers`、`errback`、`meta`、`cb_kwargs`、`route`、`priority`、`max_retries`），`method` 重置为 `GET`、重试计数归零、生成新 `id`。
- 任一 worker 抛出未处理异常时，引擎先置停止标志并让其余 worker 优雅收尾，再重抛首个异常；`thread` 模式的阻塞钩子在 worker 独立线程执行，不占事件循环，也不会留下后台线程继续领取条目。

### 修复

- process 模式子进程忽略 `SIGINT`：Ctrl-C 由父进程收敛停止标志、等待子进程退出并回收在途条目，不再因子进程先被杀而等满 `inflight_timeout`。
- supervisor 关闭宽限：进程超过 `shutdown_timeout` 后再给 5 秒有序退出，仍未退出才 `terminate`。
- 在途心跳周期改为 `max(0.05, inflight_timeout / 3)`，短超时下不再空转。

### 移除

- `AsyncSpider`、`MultiThreadSpider`、`MultiProcessSpider`。
- `Spider.execution_mode`、`Settings.purser_mode`、CLI `--purser`。
- 零参数 `start_requests(self)` 种子路径。
- `QueueError`：队列操作失败直接向上抛出原始异常。

### 文档

- 新增《语法与执行模式》设计文档，重写《从 Scrapy 迁移》与《资源会话》，同步 CLI、配置、快速开始、队列、运维与参考页。

## 0.3.0

单机可靠性大版本：移除 Redis 队列，补齐崩溃恢复、优雅关闭、会话 Cookie、robots.txt 与可观测性。

### 移除

- 移除 Redis 任务/请求队列及 `redis`、`fakeredis` 依赖。`QUEUE_BACKEND`、`REDIS_URL`、`REDIS_KEY`、`VISIBILITY_TIMEOUT` 现在会抛 `ConfigError` 并给出迁移提示。
- 移除 CLI 参数 `--queue`、`--redis-url`。
- 移除 `DomainThrottle`，由跨模式的引擎级域名限速协调器取代。

### 队列与恢复

- 队列统一为 `put` / `claim` / `ack` / `nack` / `heartbeat` / `size`，保留 at-least-once 语义、延迟重试与 FIFO/priority 排序。
- 进程模式改用共享内存 `processing` / `deadline` / owner 表：worker 心跳续期在途 deadline，`INFLIGHT_TIMEOUT`（默认 300s）到期后由例行回收重投。
- worker 崩溃时引擎按 owner 立即重投该 worker 的在途条目，再启动替补进程，不再等待在途超时。
- `WORKER_RESTART_LIMIT` 默认 `1`；超过上限才抛 `WorkerError`。
- 队列 `size()` 计入在途条目，避免替补 worker 误判任务已完成。
- `claim` 成本与队列深度解耦：FIFO 直接取队首，`priority` 入队时维持有序表、领取同样取队首；共享内存队列在 5 万条深度下仍保持千次/秒量级的领取速率（此前随深度线性退化到个位数）。
- 请求去重新增 `REQUEST_DEDUP_CAPACITY`（默认 1,000,000），`REQUEST_DEDUP_TTL` 默认 24 小时，支持 TTL + 容量双重淘汰。
- 共享内存队列的在途表、deadline、owner 与例行回收合并到 `_InflightStore`，task/request 两种队列共用同一套领取与恢复逻辑；修复 `process` 模式下请求队列反序列化时遗漏 `owners` 的问题。
- 新增请求队列背压 `REQUEST_HIGH_WATERMARK`（默认 `0` 关闭）：就绪条目达到高水位时暂停生产新请求，一个轮询周期内没有新领取时恢复生产以免多 worker 同时生产导致死锁；单 worker 自动跳过。`RequestQueue` 相应新增 `ready_size()` 与 `claimed_count()`。

### 运行时

- 全局每域名限速：`DOWNLOAD_DELAY`、`RANDOMIZE_DOWNLOAD_DELAY`、`CONCURRENT_REQUESTS_PER_DOMAIN`、`AUTOTHROTTLE_*` 在 inline/async/thread/process 四种模式下统一生效。
- 会话级 Cookie：下载器自动回放 `Set-Cookie`，`Response.cookies` 暴露原始响应头。
- 内置 robots.txt（默认关闭）：按源站缓存 `ROBOTSTXT_CACHE_TTL`，经统一下载器/限速/Cookie 抓取，禁止的请求 ack 而非重试，`meta={"robotstxt_bypass": True}` 可跳过检查。
- 优雅关闭：主线程安装 `SIGINT` / `SIGTERM` / `SIGBREAK` 处理器，关闭原因记为 `"shutdown"`，退出时显式 nack 在途条目。
- `close_spider` 恢复为在队列与 purser 关闭之前调用，与文档一致。
- 运行正常收尾但队列仍有未完成条目时抛 `ResourceUnavailable`（典型场景是会话打开重试耗尽、池耗尽），不再静默结束并误报 `finished`；少量 worker 抢先拿到全部资源、其余 worker 空闲退出仍视为成功。
- 新增 `DOWNLOADER` 设置，可用实例、类或工厂替换下载器；`HttpDownloader` 支持 `request.meta["proxy"]` 按代理复用独立 client。

### 可观测性

- `STATS_INTERVAL` 周期采样与统计日志，`STATS_EXPORTERS` 接入 `StatsExporter` 协议，关闭时做最终导出。
- 新增池 gauge：`pool.<name>.{total,open,active_leases,waiting,avg_health}` 与 `counts.<state>`。
- 新增分域名计数：`domain.<host>.{succeeded,failed,retried,dropped}`，域名表上限 1000，超出归入 `other`。
- 新增队列 gauge `queue.request.ready`（未领取请求数），用于观察 fanout 失控，是 `REQUEST_HIGH_WATERMARK` 的配套观测。
- 新增 `on_task_dropped` / `on_request_dropped` Spider 钩子与 `TASK_DROPPED` / `REQUEST_DROPPED` 信号。
- `USER_AGENT` 默认值更新为 `pcrawl/0.3`。

### 工程质量

- `SpiderContext` 字段全部标注具体类型（purser 门面、`Stats`、`SignalManager`、`WorkerRuntime`、`Downloader` 协议），Spider 钩子与生成器返回类型同步收紧。
- 包内 `mypy` 严格模式通过（purser 以静默导入隔离），CI 新增 `quality` 作业：`mypy` + `pytest --cov-fail-under=85` + `mkdocs build --strict`；ruff 规则扩展至 `E/W/F/I/B/UP/SIM`。

### 文档

- 新增《从 Scrapy 迁移》与 0.2 → 0.3 升级说明。
- 队列、运维、可观测性、配置与参考页同步为当前行为。
