# 从 Scrapy 迁移

pcrawl 的编写体验刻意贴近 Scrapy：同样的 Spider、Request/Response、中间件与 Pipeline 形状。差异主要在三处：钩子多一个 `ctx` 参数、执行模式由 Spider 类决定、资源调度由 purser 租约承担。

## 概念对照

| Scrapy | pcrawl | 说明 |
| --- | --- | --- |
| `scrapy.Spider` | `Spider` | 最简实现，按顺序处理 |
| — | `AsyncSpider` | 异步钩子，`open_session` / `start_requests` 可直接 `await` |
| `CONCURRENT_REQUESTS` | `WORKERS`（+ 执行模式） | 并发单位是 worker：线程或进程数 |
| `start_requests()` | `start_requests()` 或 `start_tasks()` | task 是业务单元，request 由 task 展开 |
| `Request(url, callback=...)` | `Request(url, callback="parse")` | 回调同样支持字符串/函数/绑定方法 |
| `response.follow(...)` | `response.follow(...)` | 行为一致，包括 route 继承 |
| `Item` / `dict` | `Item` | 经 Pipeline 处理 |
| `process_request(request, spider)` | `process_request(request, spider, ctx)` | 多一个上下文字参 |
| `process_item(item, spider)` | `process_item(item, spider, ctx)` | 同上 |
| `ITEM_PIPELINES = {Cls: 300}` | `ITEM_PIPELINES = {Cls: 300}` | 数值越小越先执行（与 Scrapy 相同） |
| `DOWNLOADER_MIDDLEWARES` | `DOWNLOADER_MIDDLEWARES` | 请求阶段升序、响应阶段降序 |
| `custom_settings` | `custom_settings` | 由类属性覆盖项目设置 |
| `CrawlerProcess.crawl(MySpider, k=v)` | `CrawlerEngine(MySpider, spider_args={"k": v})` | 参数写入 Spider 实例 |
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

Scrapy 的全局 `CONCURRENT_REQUESTS` 在 pcrawl 中没有对应项；每个 worker 串行处理一条 task/request，并发度即 `WORKERS`。

## 回调签名

pcrawl 的钩子允许接收 `ctx`（`SpiderContext`），不声明也可以：

```python
def parse(self, response):            # 与 Scrapy 相同
    yield Item(url=response.url)


def parse(self, response, ctx):       # 需要统计、设置或资源时
    ctx.stats.inc("detail_pages")
    yield Item(url=response.url, account=ctx.user.get("account", {}).get("id"))
```

`ctx` 提供 `settings`、`stats`、`signals`、`session`、`purser`、`downloader`、`runtime` 等入口。

## 迁移步骤

1. **换基类**：同步逻辑继承 `Spider`；需要 `await` 时继承 `AsyncSpider`。处理大规模任务时考虑 `MultiThreadSpider` / `MultiProcessSpider`。
2. **改钩子签名**：`process_request` / `process_response` / `process_task` / `process_item` 增加 `ctx` 形参（或保持原样，pcrawl 会自动检测）。
3. **换设置名**：按上表替换 `RETRY_*`、`FEED_*` 等键；`QUEUE_BACKEND` / `REDIS_URL` / `VISIBILITY_TIMEOUT` 已移除，设置会直接报 `ConfigError`。
4. **替换调度器/去重扩展**：不再需要 `Scheduler`、`DupeFilter`、`scrapy-redis`；去重由 `REQUEST_DEDUP_TTL` 与 `REQUEST_DEDUP_CAPACITY` 控制，进程模式共享同一份指纹表。
5. **替换扩展**：计数器与告警改写在 Spider 钩子（`on_task_dropped` / `on_request_dropped`）或 `StatsExporter` 里。
6. **资源化**：需要账号、代理、浏览器等稀缺资源时，在 `start_resources(*, mode)` 里 `create_pool(...)`，在 `open_session` 里 `acquire`，并靠 `ctx.session.leases` 管理生命周期。

## 行为差异

- **执行模式固定**：模式由 Spider 类决定，`MODE` 或 `Settings(mode=...)` 会被拒绝。
- **投递语义**：队列是 at-least-once；崩溃恢复会重投在途条目，回调需要幂等或配合 `dont_filter`。
- **进程模式要求可导入**：`spawn` 会重新导入主模块，Spider 与资源类必须定义在模块顶层。
- **单机范围**：pcrawl 不提供跨主机队列；分布式任务来源由外部系统承担，交给 `start_tasks()`。
- **信号跨进程**：`process` 模式下 worker 内的信号不会到达父进程处理器，详见 [信号与统计](observability.md#mode-visibility)。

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

## 从 0.3 升级到 0.4

0.4 对齐 purser 0.9 的租约范式，并新增本地用量计数。

| 项 | 变化 |
| --- | --- |
| 依赖 | `pypurser>=0.9.1` |
| 租约语法 | 租约的 `renew()` / `release()` 与所属钩子同范式：异步钩子直接 `await`，同步钩子直接调用；不再需要 `_maybe_await` 之类的双态辅助函数 |
| 同步 worker 租约 | `SyncProcessPurser` 的 worker 句柄返回 `SyncRemotePool`，其租约是 `SyncRemoteLease`（阻塞）；`ProcessPurser` 返回可 `await` 的 `RemoteLease`。多线程 / 多进程模式由父对象风格决定 |
| 用量计数 | 新增 `await lease.mark_used(n=1)`（同步钩子里 `lease.mark_used(n=1)`）：累计 `used`，超过 `use_limit` 的调用抛 `LeaseLimitReached`（`used` 不变）。引擎自动以 `QUOTA_EXHAUSTED` 回收会话并重新排队当前条目，不消耗重试预算；不再需要手写 `lease.used = n` + `renew(used=...)` 的配额探测 |
| 生命周期范式 | 租约的 `mark_used()` / `renew()` / `release()` / `ban()` 与所属钩子同范式：异步钩子全部 `await`，同步钩子全部直接调用；属性读写保持同步 |
| 封禁 | 用 `await lease.ban(reason=...)` 一步完成“BANNED 归还 + 资源退役 + 撤销同资源其他租约”，不再手拼 `release(...)` + `pool.admin.ban(...)` |
| 默认 UA | `USER_AGENT` 默认值改为 `pcrawl/0.4` |

迁移要点：

- 删除 `_maybe_await` 一类的辅助函数，按钩子范式直接写 `await lease.release(...)`（异步）或 `lease.release(...)`（同步）；
- 把 `lease.used = n` 加 `await lease.renew(used=n)` 的写法换成 `await lease.mark_used()`（同步钩子去掉 `await`）；
- 捕获 `LeaseLimitReached` 的自定义逻辑可以删掉：未捕获即由引擎按用量到顶处理，见[资源会话](resources.md)的“用量到顶”一节。
