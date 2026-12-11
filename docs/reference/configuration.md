# 配置项

完整合并规则与示例见 [配置分层](../guides/configuration.md)。本页是字段速查。

字段默认值集中在 `pcrawl/default_settings.py`（全大写常量），`Settings` 字段与之一一对应。

## 加载顺序

```python
Settings.load(
    settings_module=None,
    *,
    overrides=None,
    base=None,
    use_env=True,
    config_file="pcrawl.cfg",
    search_parents=True,
)
```

默认值 → 设置模块（参数 / `PCRAWL_SETTINGS_MODULE` / `pcrawl.cfg`）→ `overrides`。

`config_file` 为默认名 `pcrawl.cfg` 且 `search_parents=True` 时从当前目录向上查找；显式传入其他路径时只读该文件，不向上查找。`search_parents=False` 或 `config_file=None` 可关闭配置文件读取。

`CrawlerEngine` 在此基础上继续叠加：

1. `Spider.custom_settings`；
2. `CrawlerEngine(settings={...})`（CLI 参数也在此层）。

## 字段

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `name` | `str` | `pcrawl` | worker id 前缀 |
| `workers` | `int` | `1` | 各模式的 runtime 数：async 协程 / thread 线程 / process 进程 |
| `idle_timeout` | `float` | `2.0` | 已开会话中持续无可领取条目时的等待秒数 |
| `keep_alive` | `bool` | `False` | worker 是否常驻 |
| `queue_order` | `"fifo" \| "priority"` | `fifo` | 出队顺序 |
| `claim_poll_interval` | `float` | `0.2` | 空队列轮询间隔 |
| `inflight_timeout` | `float` | `300.0` | process 模式已领取条目的在途截止时间；心跳会续期，过期未 ack 的条目重新入队 |
| `task_max_retries` | `int` | `3` | task 最大重试次数 |
| `task_retry_delay` | `float` | `1.0` | task 重试延迟 |
| `task_seed_high_watermark` | `int` | `1000` | `start_tasks` 流式生产的队列高水位；`0` 关闭背压 |
| `task_dedup_ttl` | `float` | `0.0` | Task 指纹保留秒数；`0` 关闭 Task 去重 |
| `task_dedup_capacity` | `int` | `1_000_000` | Task 去重指纹表条目上限；超限先清过期指纹，仍超限则按插入顺序淘汰；`0` 不限制 |
| `request_high_watermark` | `int` | `0` | 请求队列背压：就绪条目达到高水位时暂停生产新请求；`0` 关闭，单 worker 不生效 |
| `request_max_retries` | `int` | `2` | request 最大重试次数 |
| `request_retry_delay` | `float` | `1.0` | request 基础延迟 |
| `request_retry_http_codes` | `tuple[int, ...]` | `(429, 500, 502, 503, 504)` | 触发重试的状态码 |
| `request_retry_priority_adjust` | `int` | `-1` | 重试优先级调整 |
| `request_retry_max_delay` | `float` | `60.0` | `Retry-After` 上限 |
| `request_dedup_ttl` | `float` | `86400.0` | 请求指纹保留秒数；`0` 为队列生命周期内永久 |
| `request_dedup_capacity` | `int` | `1_000_000` | 去重指纹表条目上限；超限先清过期指纹，仍超限则按插入顺序淘汰；`0` 不限制 |
| `download_timeout` | `float` | `30.0` | 下载超时 |
| `download_delay` | `float` | `0.0` | 同域名请求最小间隔 |
| `randomize_download_delay` | `bool` | `False` | 在 `download_delay` 的 0.5–1.5 倍间随机 |
| `concurrent_requests_per_domain` | `int` | `0` | 同域名并发上限；`0` 不限制 |
| `autothrottle_enabled` | `bool` | `False` | 根据失败状态自动增减域名延迟 |
| `autothrottle_start_delay` | `float` | `1.0` | 自适应延迟初始值 |
| `autothrottle_max_delay` | `float` | `60.0` | 自适应延迟上限 |
| `callback_exceptions_fatal` | `bool` | `False` | 回调异常默认记录并继续；`True` 时向上抛出 |
| `user_agent` | `str` | `pcrawl/0.4` | 默认 UA，同时用于 robots.txt 的 `User-Agent` 匹配 |
| `trust_env` | `bool` | `False` | httpx 是否读取代理环境变量 |
| `shutdown_timeout` | `float` | `30.0` | process 优雅退出等待（含重启后收敛） |
| `worker_restart_limit` | `int` | `1` | process worker 异常退出后的重启次数；耗尽后抛 `WorkerError` |
| `robotstxt_obey` | `bool` | `False` | 是否遵循 robots.txt；开启后被禁止的请求计入 `request_robotstxt_forbidden` |
| `robotstxt_cache_ttl` | `float` | `3600.0` | robots.txt 按 origin 缓存的秒数 |
| `feed_output` | `str \| None` | `None` | 导出文件路径；文件名后缀决定默认格式 |
| `feed_format` | `str \| None` | `None` | 显式覆盖格式：`jsonl` / `json` / `csv` |
| `feed_append` | `bool` | `False` | 追加到已有导出文件 |
| `feed_encoding` | `str` | `utf-8` | 导出文件编码 |
| `feed_temp_dir` | `str \| None` | `None` | 引擎内部使用的 worker 临时目录，无需手填 |
| `downloader_middlewares` | 任意组件声明 | `()` | 下载器中间件 |
| `downloader` | 实例 / 类 / 工厂 | `None` | 替换下载器；为空时使用 `HttpDownloader`，类可实现 `from_settings`；实例会被所有 worker 共享 |
| `spider_middlewares` | 任意组件声明 | `()` | Spider 中间件 |
| `spider_modules` | 任意列表声明 | `()` | 扫描 spider 类的模块，递归导入；`pcrawl crawl`/`list` 使用 |
| `newspider_module` | `str \| None` | `None` | `pcrawl genspider` 生成文件的包 |
| `item_pipelines` | 任意组件声明 | `()` | Item Pipeline |
| `resource_retries` | `int` | `3` | 单个 worker 连续打开会话失败（无资源 / 租约丢失）的重试上限 |
| `mp_start_method` | `str` | `spawn` | multiprocessing 启动方式 |
| `log_enabled` | `bool` | `True` | 关闭时 root handler 为 `NullHandler` |
| `log_file` | `str \| None` | `None` | 日志文件；为空时写 stderr |
| `log_file_append` | `bool` | `True` | `False` 时每次运行截断 |
| `log_format` | `str` | `%(asctime)s [%(name)s] %(levelname)s: %(message)s` | 可引用 `%(spider)s` |
| `log_dateformat` | `str` | `%Y-%m-%d %H:%M:%S` | 时间格式 |
| `log_encoding` | `str` | `utf-8` | 文件编码 |
| `log_level` | `str` | `INFO` | handler 级别；`Crawled` 日志为 DEBUG |
| `log_levels` | `dict` | `{}` | 覆盖第三方 logger 级别 |
| `log_short_names` | `bool` | `False` | `pcrawl.engine` 显示为 `pcrawl` |
| `log_stdout` | `bool` | `False` | 把 stdout 重定向到日志 |
| `log_install_root_handler` | `bool` | `True` | 是否安装 root handler |
| `log_formatter` | `str` | `pcrawl.logformatter:LogFormatter` | crawled/dropped 日志格式 |
| `stats_interval` | `float` | `10.0` | `>0` 时按秒周期采样资源池统计、调用 exporter 并输出一次统计日志；`0` 关闭周期采样 |
| `stats_exporters` | 任意组件声明 | `()` | `StatsExporter` 实现的导入路径或类；周期调用 `export(stats)`，退出时再导出一次 |
| `process_stats_interval` | `float` | `2.0` | process worker 向父进程上报统计增量的间隔 |

## Scrapy 别名

| 别名 | 字段 |
| --- | --- |
| `NAME` | `name` |
| `WORKERS` | `workers` |
| `CONCURRENCY` / `CONCURRENT_REQUESTS` | `workers` |
| `IDLE_TIMEOUT` | `idle_timeout` |
| `KEEP_ALIVE` | `keep_alive` |
| `QUEUE_ORDER` | `queue_order` |
| `CLAIM_POLL_INTERVAL` | `claim_poll_interval` |
| `INFLIGHT_TIMEOUT` | `inflight_timeout` |
| `MAX_RETRIES` / `RETRY_TIMES` | `request_max_retries` |
| `RETRY_DELAY` | `request_retry_delay` |
| `TASK_MAX_RETRIES` | `task_max_retries` |
| `TASK_RETRY_DELAY` | `task_retry_delay` |
| `TASK_SEED_HIGH_WATERMARK` | `task_seed_high_watermark` |
| `TASK_DEDUP_TTL` | `task_dedup_ttl` |
| `TASK_DEDUP_CAPACITY` | `task_dedup_capacity` |
| `REQUEST_HIGH_WATERMARK` | `request_high_watermark` |
| `RETRY_HTTP_CODES` | `request_retry_http_codes` |
| `RETRY_PRIORITY_ADJUST` | `request_retry_priority_adjust` |
| `RETRY_MAX_DELAY` | `request_retry_max_delay` |
| `REQUEST_DEDUP_TTL` | `request_dedup_ttl` |
| `REQUEST_DEDUP_CAPACITY` | `request_dedup_capacity` |
| `DOWNLOAD_TIMEOUT` | `download_timeout` |
| `DOWNLOAD_DELAY` | `download_delay` |
| `RANDOMIZE_DOWNLOAD_DELAY` | `randomize_download_delay` |
| `CONCURRENT_REQUESTS_PER_DOMAIN` | `concurrent_requests_per_domain` |
| `AUTOTHROTTLE_ENABLED` | `autothrottle_enabled` |
| `AUTOTHROTTLE_START_DELAY` | `autothrottle_start_delay` |
| `AUTOTHROTTLE_MAX_DELAY` | `autothrottle_max_delay` |
| `CALLBACK_EXCEPTIONS_FATAL` | `callback_exceptions_fatal` |
| `USER_AGENT` | `user_agent` |
| `TRUST_ENV` | `trust_env` |
| `SHUTDOWN_TIMEOUT` | `shutdown_timeout` |
| `WORKER_RESTART_LIMIT` | `worker_restart_limit` |
| `ROBOTSTXT_OBEY` / `ROBOTSTXT_CACHE_TTL` | `robotstxt_obey` / `robotstxt_cache_ttl` |
| `FEED_OUTPUT` / `FEED_URI` | `feed_output` |
| `FEED_FORMAT` / `FEED_APPEND` / `FEED_ENCODING` | `feed_format` / `feed_append` / `feed_encoding` |
| `FEED_TEMP_DIR` | `feed_temp_dir` |
| `DOWNLOADER_MIDDLEWARES` | `downloader_middlewares` |
| `DOWNLOADER` | `downloader` |
| `SPIDER_MIDDLEWARES` | `spider_middlewares` |
| `SPIDER_MODULES` | `spider_modules` |
| `ITEM_PIPELINES` | `item_pipelines` |
| `RESOURCE_RETRIES` | `resource_retries` |
| `MP_START_METHOD` | `mp_start_method` |
| `LOG_LEVEL` | `log_level` |
| `LOG_ENABLED` / `LOG_FILE` / `LOG_FILE_APPEND` | `log_enabled` / `log_file` / `log_file_append` |
| `LOG_FORMAT` / `LOG_DATEFORMAT` / `LOG_ENCODING` | `log_format` / `log_dateformat` / `log_encoding` |
| `LOG_LEVELS` / `LOG_SHORT_NAMES` / `LOG_STDOUT` | `log_levels` / `log_short_names` / `log_stdout` |
| `LOG_INSTALL_ROOT_HANDLER` / `LOG_FORMATTER` | `log_install_root_handler` / `log_formatter` |
| `NEWSPIDER_MODULE` | `newspider_module` |
| `STATS_INTERVAL` | `stats_interval` |
| `STATS_EXPORTERS` | `stats_exporters` |
| `PROCESS_STATS_INTERVAL` | `process_stats_interval` |

别名在设置模块、`Settings(**kwargs)`、`custom_settings` 与 `-s` 中都能识别；未识别的键保存在扩展区，可用 `get()` 读取。

## 校验规则

`validate()` 拒绝：

- 未知的 `queue_order`；
- `workers < 1`；
- 任一重试次数（`task_max_retries` / `request_max_retries` / `worker_restart_limit` / `resource_retries`）为负；
- `task_seed_high_watermark < 0`、`task_dedup_ttl < 0`、`task_dedup_capacity < 0`；
- `request_high_watermark < 0`；
- `request_retry_delay < 0`、`request_retry_max_delay < request_retry_delay`；
- `request_dedup_ttl < 0`、`request_dedup_capacity < 0`；
- `inflight_timeout <= 0`；
- `download_delay < 0`、`concurrent_requests_per_domain < 0`；
- `autothrottle_start_delay < 0`、`autothrottle_max_delay < autothrottle_start_delay`；
- `robotstxt_cache_ttl < 0`；
- `process_stats_interval <= 0`；
- `feed_encoding` 为空；
- `log_level` 不是合法级别，或 `stats_interval < 0`；
- 扩展区出现 `MODE` / `PCRAWL_MODE`（执行模式只能是 `CrawlerEngine` 参数或 CLI `--mode`）；
- 扩展区出现已移除的键（见下两节）。

## 已移除（0.4.0）

| 已移除的键 | 报错提示 / 迁移方式 |
| --- | --- |
| `MODE` / `PCRAWL_MODE` | 执行模式上移为 `CrawlerEngine(mode=...)` 或 CLI `--mode`；删除该键 |
| `PURSER_MODE` / `purser_mode` | 门面由 `start_resources(*, mode)` 返回，引擎按 (语法, 模式) 校验；删除该键 |

资源池与 purser 后端参数不再通过 `Settings` 声明；在 `start_resources(self, *, mode)` 中按当前模式构造对应门面（`Purser` / `ThreadPurser` / `ProcessPurser` 及其 `Sync*` 版本）并调用它的 `create_pool(...)`。

## 已移除（0.3.0）

0.3.0 移除了 Redis 队列，进程模式统一走 `multiprocessing.Manager` 共享内存队列。以下键写在设置模块、`custom_settings` 或 `-s` 中时，`validate()` 会直接抛 `ConfigError`，不会静默回退：

| 已移除的键 | 报错提示 / 迁移方式 |
| --- | --- |
| `QUEUE_BACKEND` | 队列后端由执行模式决定；删除该键 |
| `REDIS_URL` | Redis 队列已在 0.3.0 移除；删除该键 |
| `REDIS_KEY` | Redis 队列已在 0.3.0 移除；删除该键 |
| `VISIBILITY_TIMEOUT` | 改用 `INFLIGHT_TIMEOUT` |

资源池与 purser 后端参数不再通过 `Settings` 声明；在 `start_resources(self, *, mode)` 中直接构造 `Purser` / `ProcessPurser` / `SyncProcessPurser` 并调用它们的 `create_pool(...)`。
