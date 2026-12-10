# 更新日志

## 0.4.0

对齐 purser 0.9 的租约范式，新增本地用量计数。

### 变更（不兼容）

- 依赖 `pypurser>=0.9.1`：`RemoteLease` 的 `renew()` / `release()` 改为 `async`；`use_limit=N` 允许完整完成 N 次使用。
- 同步 worker（`SyncProcessPurser`）拿到的租约是 `SyncRemoteLease`，`renew()` / `release()` / `with` 均为阻塞调用；异步 worker（`ProcessPurser`）拿到可 `await` 的 `RemoteLease`。租约语法始终与钩子范式一致，调用点不再需要 `_maybe_await`。
- 租约生命周期完整对齐钩子范式：`mark_used()` / `expired()` / `renew()` / `release()` / `ban()` 在异步钩子里全部 `await`，同步钩子里全部直接调用；属性读写保持同步。
- `ctx.invalidate(outcome)` 改为 `async`，需写成 `await ctx.invalidate(...)`；`ctx.session.invalidate(...)` 同样是协程。
- 删除 `WorkerSession.release(name, outcome=...)`：提前归还直接对租约调用 `await lease.release(...)`（同步钩子里 `lease.release(...)`），`release()` 幂等。
- `USER_AGENT` 默认值改为 `pcrawl/0.4`。

### 新增

- `CrawlerEngine` 新增 `spider_args`：Python 脚本可向 Spider 构造传参（等价 Scrapy 的 `CrawlerProcess.crawl(MySpider, **kwargs)`），参数写入实例属性，父实例与每个 thread/process worker 实例共用同一份；传入 Spider 实例时再给 `spider_args` 报 `ConfigError`。
- CLI `crawl` 支持 Scrapy 风格的 `-a NAME=VALUE`（可重复，值按 `-s` 的字面量规则解析）；新增 `pcrawl.cmdline.execute`，在 Python 脚本中执行完整 CLI 并抛出带退出码的 `SystemExit`。
- `LeaseLimitReached` 纳入会话管理：引擎以 `QUOTA_EXHAUSTED` 回收会话，当前条目重新排队且不消耗重试预算；`open_session` 阶段触顶按容量不足重试。
- `lease.ban(reason=...)` 一步完成“BANNED 归还 + 资源退役 + 撤销同资源其他租约”，替代手拼 `release(...)` + `pool.admin.ban(...)`；幂等，可配合 `await ctx.invalidate(...)` 换资源。
- 文档新增 `await lease.mark_used()` 的用量到顶用法：`use_limit=N` 的第 N 次使用成功，第 N+1 次调用才抛 `LeaseLimitReached` 触发换资源。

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
