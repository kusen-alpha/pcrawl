# 从 Scrapy 迁移

pcrawl 的编写体验刻意贴近 Scrapy：同样的 Spider、Request/Response、中间件与 Pipeline 形状。差异主要在三处：钩子多一个 `ctx` 参数、语法由基类决定（`Spider` 异步 / `SyncSpider` 阻塞）、执行模式由引擎调用点决定（`inline` / `thread` / `process`）；资源调度由 purser 租约承担。

## 概念对照

| Scrapy | pcrawl | 说明 |
| --- | --- | --- |
| `scrapy.Spider`（`def parse`） | `SyncSpider` | 钩子保持普通函数/生成器，迁移成本最低 |
| — | `Spider` | 异步钩子，`open_session` / `start_requests` 可直接 `await` |
| `CONCURRENT_REQUESTS` | `WORKERS` + `mode` | 并发单位是 worker：`inline` 协程、`thread` 线程、`process` 进程 |
| `start_requests()` | `start_tasks()` 或 `start_requests(task, ctx)` | task 是业务单元，request 由 task 展开；零参数种子形态已删除 |
| `Request(url, callback=...)` | `Request(url, callback="parse")` | 回调同样支持字符串/函数/绑定方法 |
| `response.follow(...)` | `response.follow(...)` | 行为一致，包括 route 继承 |
| `Item` / `dict` | `Item` | 经 Pipeline 处理 |
| `process_request(request, spider)` | `process_request(request, spider, ctx)` | 多一个上下文字参 |
| `process_item(item, spider)` | `process_item(item, spider, ctx)` | 同上 |
| `ITEM_PIPELINES = {Cls: 300}` | `ITEM_PIPELINES = {Cls: 300}` | 数值越小越先执行（与 Scrapy 相同） |
| `DOWNLOADER_MIDDLEWARES` | `DOWNLOADER_MIDDLEWARES` | 请求阶段升序、响应阶段降序 |
| `custom_settings` | `custom_settings` | 由类属性覆盖项目设置 |
| `CrawlerProcess.crawl(MySpider, k=v)` | `CrawlerEngine(MySpider, mode=..., spider_args={"k": v})` | 参数写入 Spider 实例 |
| `scrapy crawl name -a k=v` | `pcrawl crawl name -a k=v` | 值按 Python 字面量解析 |
| `scrapy.cmdline.execute([...])` | `pcrawl.cmdline.execute([...])` | 脚本内执行完整 CLI，抛 `SystemExit` |
| `settings.py` | 项目设置模块 + `-s KEY=VALUE` | 分层：项目 → `custom_settings` → 显式覆盖 |
| `Scheduler` + `DupeFilter` | 任务/请求队列 + 指纹去重 | 见 [队列与持久化](queues.md) |
| `CloseSpider(reason)` | `CloseSpider(reason)` | 关闭原因进入 `close_spider(reason)` |
| `scrapy crawl name -s X=Y` | `pcrawl crawl name -s X=Y` | CLI 形状一致 |
| `-o items.jsonl` | `-o items.jsonl` / `-O items.jsonl` | 追加 / 覆盖 |

## 设置名对照

| Scrapy | pcrawl |
| --- | --- |
| `CONCURRENT_REQUESTS_PER_DOMAIN` | `CONCURRENT_REQUESTS_PER_DOMAIN`（0 表示不限） |
| `DOWNLOAD_DELAY` / `RANDOMIZE_DOWNLOAD_DELAY` | 同名 |
| `DOWNLOAD_TIMEOUT` | 同名 |
| `USER_AGENT` | 同名（默认 `pcrawl/0.4`） |
| `ROBOTSTXT_OBEY` | 同名（默认 `False`，经统一下载器抓取并缓存） |
| `RETRY_TIMES` | `REQUEST_MAX_RETRIES` |
| `RETRY_HTTP_CODES` | `REQUEST_RETRY_HTTP_CODES` |
| `RETRY_PRIORITY_ADJUST` | `REQUEST_RETRY_PRIORITY_ADJUST` |
| `AUTOTHROTTLE_ENABLED` / `AUTOTHROTTLE_START_DELAY` / `AUTOTHROTTLE_MAX_DELAY` | 同名 |
| `LOG_LEVEL` / `LOG_FILE` / `LOG_FORMAT` / `LOG_SHORT_NAMES` | 同名 |
| `FEED_EXPORT_ENCODING` | `FEED_ENCODING` |

Scrapy 的全局 `CONCURRENT_REQUESTS` 在 pcrawl 中没有对应项；每个 worker 串行处理一条 task/request，并发度即 `WORKERS`，载体由 `mode` 选择。

## 回调签名

钩子允许接收 `ctx`（`SpiderContext` / `SyncSpiderContext`），不声明也可以。写法必须与基类一致：

```python
class SyncDetailSpider(SyncSpider):        # Scrapy 代码原样搬过来
    def parse(self, response):
        yield Item(url=response.url)


class DetailSpider(Spider):                # 需要 await 时
    async def parse(self, response, ctx=None):
        ctx.stats.inc("detail_pages")
        yield Item(url=response.url)
```

`ctx` 提供 `settings`、`stats`、`signals`、`session`、`purser`、`downloader`、`runtime` 等入口。中间件、Pipeline、统计导出器与信号接收器也跟随蜘蛛语法：`SyncSpider` 的组件写 `def`，`Spider` 的组件写 `async def`。

## 迁移步骤

1. **换基类**：现有 Scrapy 蜘蛛逻辑直接继承 `SyncSpider`；想用 `await`、异步客户端时继承 `Spider`，把钩子改成 `async def`。
2. **改钩子签名**：`start_requests` 改为 `start_tasks` + `start_requests(task, ctx)`；`process_request` / `process_response` / `process_task` / `process_item` 增加 `ctx` 形参（或保持原样，pcrawl 会自动检测）。
3. **换设置名**：按上表替换 `RETRY_*`、`FEED_*` 等键；`QUEUE_BACKEND` / `REDIS_URL` / `VISIBILITY_TIMEOUT` / `PURSER_MODE` / `MODE` 已移除，写入会直接报 `ConfigError`。
4. **替换调度器/去重扩展**：不再需要 `Scheduler`、`DupeFilter`、`scrapy-redis`；去重由 `REQUEST_DEDUP_TTL` 与 `REQUEST_DEDUP_CAPACITY` 控制，进程模式共享同一份指纹表。
5. **选执行模式**：`CrawlerEngine(..., mode="thread")` 或 `pcrawl crawl ... --mode thread`；`workers` 只决定数量。
6. **替换扩展**：计数器与告警改写在 Spider 钩子（`on_task_dropped` / `on_request_dropped`）或 `StatsExporter` 里。
7. **资源化**：需要账号、代理、浏览器等稀缺资源时，在 `start_resources(*, mode)` 里按 (语法, 模式) 构造门面并 `create_pool(...)`，在 `open_session` 里 `acquire`，并靠 `ctx.session.leases` 管理生命周期。

## 行为差异

- **语法固定、模式自由**：语法由基类决定，模式由 `CrawlerEngine(mode=...)` 或 CLI `--mode` 决定；`MODE` 设置会被拒绝。
- **投递语义**：队列是 at-least-once；崩溃恢复会重投在途条目，回调需要幂等或配合 `dont_filter`。
- **进程模式要求可导入**：`spawn` 会重新导入主模块，Spider 与资源类必须定义在模块顶层。
- **单机范围**：pcrawl 不提供跨主机队列；分布式任务来源由外部系统承担，交给 `start_tasks()`。
- **信号跨进程**：`process` 模式下 worker 内的信号不会到达父进程处理器，详见 [信号与统计](observability.md#mode-visibility)。

## 从 0.3 升级到 0.4

0.4 把语法与模式拆成两条正交轴，并新增本地用量计数。

| 项 | 变化 |
| --- | --- |
| 基类 | `Spider` 改为异步语法；新增 `SyncSpider` 承载阻塞钩子；删除 `AsyncSpider`、`MultiThreadSpider`、`MultiProcessSpider` |
| 执行模式 | 上移为 `CrawlerEngine(mode=...)` 与 CLI `--mode`；删除 `Spider.execution_mode`、`MODE` 设置、`purser_mode` 设置与 `--purser` 选项 |
| 种子 | 零参数 `start_requests()` 形态删除，种子只走 `start_tasks(ctx=None)` |
| 上下文 | 双上下文孪生：`SpiderContext`（`await ctx.invalidate(...)`）与 `SyncSpiderContext`（`ctx.invalidate(...)`）字段一致 |
| 门面矩阵 | 每格唯一：内联 `Purser` / `SyncPurser`，线程 `ThreadPurser` / `SyncThreadPurser`，进程 `ProcessPurser` / `SyncProcessPurser` |
| 依赖 | `pypurser>=0.9.1` |
| 租约语法 | 租约的 `renew()` / `release()` 与所属钩子同范式：异步钩子直接 `await`，同步钩子直接调用；不再需要 `_maybe_await` 之类的双态辅助函数 |
| 同步 worker 租约 | `SyncProcessPurser` 的 worker 句柄返回 `SyncRemotePool`，其租约是 `SyncRemoteLease`（阻塞）；`ProcessPurser` 返回可 `await` 的 `RemoteLease`。多线程 / 多进程模式由父对象风格决定 |
| 用量计数 | 新增 `await lease.mark_used(n=1)`（同步钩子里 `lease.mark_used(n=1)`）：累计 `used`，超过 `use_limit` 的调用抛 `LeaseLimitReached`（`used` 不变）。引擎自动以 `QUOTA_EXHAUSTED` 回收会话并重新排队当前条目，不消耗重试预算 |
| 生命周期范式 | 租约的 `mark_used()` / `renew()` / `release()` / `ban()` 与所属钩子同范式：异步钩子全部 `await`，同步钩子全部直接调用；属性读写保持同步 |
| 封禁 | 用 `await lease.ban(reason=...)` 一步完成“BANNED 归还 + 资源退役 + 撤销同资源其他租约”，不再手拼 `release(...)` + `pool.admin.ban(...)` |
| 默认 UA | `USER_AGENT` 默认值改为 `pcrawl/0.4` |

迁移要点：

- 旧 `Spider` 上的 `def parse` 等同步钩子移到 `SyncSpider`；想保留异步写法则改成 `async def` 并继续继承 `Spider`；
- 删除 `_maybe_await` 一类的辅助函数，按钩子范式直接写 `await lease.release(...)`（异步）或 `lease.release(...)`（同步）；
- 把 `lease.used = n` 加 `await lease.renew(used=n)` 的写法换成 `await lease.mark_used()`（同步钩子去掉 `await`）；
- 捕获 `LeaseLimitReached` 的自定义逻辑可以删掉：未捕获即由引擎按用量到顶处理，见[资源会话](resources.md)的“用量到顶”一节；
- 异步门面取池用 `await purser.get_pool(name)`，阻塞门面用 `purser.pool(name)`；`ThreadPurser` 没有 `pool()` 别名。

## 从 0.2 升级到 0.3

| 项 | 变化 |
| --- | --- |
| Redis 队列 | 已移除；`QUEUE_BACKEND` / `REDIS_URL` / `REDIS_KEY` / `VISIBILITY_TIMEOUT` 报 `ConfigError` 并给出迁移提示；CLI 去掉 `--queue` / `--redis-url` |
| 进程模式 | 固定使用 `multiprocessing.Manager` 共享内存队列 |
| 在途恢复 | 新增 `INFLIGHT_TIMEOUT`（默认 300s）+ worker 心跳；worker 崩溃时其条目立即重投，受 `WORKER_RESTART_LIMIT`（默认 1）控制重启 |
| 请求去重 | 新增 `REQUEST_DEDUP_CAPACITY`（默认 1,000,000），`REQUEST_DEDUP_TTL` 默认 24 小时 |
| 关闭流程 | 引擎在主线程安装 `SIGINT` / `SIGTERM` / `SIGBREAK`，关闭原因记为 `"shutdown"`，退出时显式 nack 在途条目 |
| 会话 Cookie | 新增会话级 cookie jar，下载器自动回放，`Response.cookies` 暴露原始 `Set-Cookie` |
| robots.txt | 新增内置支持（默认关闭）与按源站缓存 `ROBOTSTXT_CACHE_TTL` |
| 统计 | 新增 `STATS_INTERVAL` 周期采样、池 gauge、分域名计数、`StatsExporter` 协议与 `STATS_EXPORTERS` |
| 丢弃观测 | 新增 `on_task_dropped` / `on_request_dropped` 钩子与 `TASK_DROPPED` / `REQUEST_DROPPED` 信号 |

完整设置列表见 [配置项](../reference/configuration.md)。
