# 配置分层

pcrawl 的配置采用 Scrapy 风格的分层合并：默认值 → 项目设置 → `custom_settings` → 调用方覆盖。执行模式不在配置里：它由 `CrawlerEngine(mode=...)` 或 CLI `--mode` 决定，语法由蜘蛛基类决定。

## 合并顺序

```mermaid
flowchart LR
    D[Settings 默认值] --> M[项目设置模块]
    M --> C[Spider.custom_settings]
    C --> E[engine settings / CLI]
```

优先级从低到高：

1. `default_settings.py` 中的默认值（`Settings` 字段默认值也来自这里）；
2. 设置模块：`settings_module` 参数，否则环境变量 `PCRAWL_SETTINGS_MODULE`，否则从当前目录向上查找的 `pcrawl.cfg` 的 `[settings] default`；
3. `Spider.custom_settings`；
4. `CrawlerEngine(..., settings={...})`，CLI 参数也走这一层。

`pcrawl.cfg` 向上查找：从当前目录开始，逐级向上直到文件系统根；显式传入其他 `config_file` 路径时不向上查找。`Settings.load(..., search_parents=False)` 可关闭该行为。CLI 找到项目根后会把它加入 `sys.path`，因此在项目子目录中也能导入项目模块。

!!! tip "custom_settings 使用 Settings 对象时只覆盖显式值"
    写成 `custom_settings = Settings(workers=4)` 时，只有 `workers` 进入覆盖层。
    未显式赋值的字段不会把默认值“压”回上一层，因此设置模块里的 `download_timeout` 等仍然生效。

!!! warning "Spider 上不再有 settings 属性"
    Scrapy 风格的 `Spider.settings` 属性已被移除；构造引擎或 `pcrawl settings --spider` 时定义它会抛 `ConfigError`，请改用 `custom_settings`。

设置模块只读取大写名称：

```python
# myproject/settings.py
WORKERS = 4
REQUEST_MAX_RETRIES = 3
ITEM_PIPELINES = {"myproject.pipelines.JsonlPipeline": 100}
```

```python
from pcrawl import CrawlerEngine

engine = CrawlerEngine(MySpider, settings_module="myproject.settings")
```

`pcrawl.cfg` 只负责指向模块：

```ini
[settings]
default = myproject.settings
```

## Scrapy 风格别名

设置模块、`-s` 和 `custom_settings` 都接受 Scrapy 名称：

| Scrapy 名称 | pcrawl 字段 |
| --- | --- |
| `CONCURRENT_REQUESTS` / `CONCURRENCY` | `workers` |
| `MAX_RETRIES` / `RETRY_TIMES` | `request_max_retries` |
| `RETRY_DELAY` | `request_retry_delay` |
| `RETRY_HTTP_CODES` | `request_retry_http_codes` |
| `RETRY_PRIORITY_ADJUST` | `request_retry_priority_adjust` |
| `RETRY_MAX_DELAY` | `request_retry_max_delay` |
| `DOWNLOAD_TIMEOUT` | `download_timeout` |
| `USER_AGENT` | `user_agent` |
| `DOWNLOADER_MIDDLEWARES` | `downloader_middlewares` |
| `SPIDER_MIDDLEWARES` | `spider_middlewares` |
| `SPIDER_MODULES` | `spider_modules` |
| `ITEM_PIPELINES` | `item_pipelines` |
| `RESOURCE_RETRIES` | `resource_retries` |
| `QUEUE_ORDER` / `INFLIGHT_TIMEOUT` | 同名语义 |
| `ROBOTSTXT_OBEY` / `ROBOTSTXT_CACHE_TTL` | `robotstxt_obey` / `robotstxt_cache_ttl` |
| `STATS_INTERVAL` / `STATS_EXPORTERS` | `stats_interval` / `stats_exporters` |
| `LOG_LEVEL` | `log_level` |
| `LOG_ENABLED` / `LOG_FILE` / `LOG_FORMAT` | `log_enabled` / `log_file` / `log_format` |
| `NEWSPIDER_MODULE` | `newspider_module` |

未知的大写名称不会报错，会原样保存在 `Settings` 中，扩展可以用 `settings.get("MY_KEY")` 读取。

## 读取与修改

`Settings` 同时支持属性和映射式访问：

```python
from pcrawl import Settings

settings = Settings()
settings.set("CONCURRENT_REQUESTS", 8)
settings.update({"download_timeout": 15, "myplugin_batch": 100})

assert settings.getint("workers") == 8
assert settings.getfloat("download_timeout") == 15.0
assert settings.getbool("keep_alive") is False
assert settings.getlist("request_retry_http_codes") == [429, 500, 502, 503, 504]
assert settings["myplugin_batch"] == 100
assert settings.get("myplugin_batch") == 100
```

| 方法 | 说明 |
| --- | --- |
| `get` / `getint` / `getfloat` / `getbool` / `getlist` / `getdict` | 带类型转换的读取 |
| `set` / `update` / `setdefault` / `setdict` | 修改并记录为显式值 |
| `setmodule` / `from_module` | 从模块导入大写名称 |
| `load` | 按“默认值 → 模块 → overrides”加载 |
| `merge` | 叠加 `Settings` 或 mapping（`--spider` 用它合并 `custom_settings`） |
| `replace` / `copy` | 复制后修改，避免共享可变配置 |
| `to_dict` / `explicit_values` | 全量快照 / 仅显式覆盖 |
| `validate` | 引擎启动前校验枚举与数值边界 |

## 全部配置项

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `name` | `pcrawl` | worker id 前缀 |
| `workers` | `1` | 各模式的 runtime 数：inline 协程、thread 线程、process 进程 |
| `idle_timeout` | `2.0` | 已开会话中持续无可领取条目时，等待多久退出会话 |
| `keep_alive` | `False` | worker 在队列空时是否继续等待新任务 |
| `queue_order` | `fifo` | `fifo` / `priority` |
| `claim_poll_interval` | `0.2` | 空队列轮询间隔 |
| `inflight_timeout` | `300.0` | process 模式已领取条目的在途截止时间；心跳续期，过期未 ack 则重新入队 |
| `task_max_retries` | `3` | task 默认最大重试次数 |
| `task_retry_delay` | `1.0` | task 重试延迟 |
| `task_dedup_ttl` | `0.0` | Task 指纹保留秒数；`0` 关闭 Task 去重 |
| `task_dedup_capacity` | `1_000_000` | Task 指纹表条目上限；超限先清过期、再按插入顺序淘汰；`0` 不限制 |
| `request_max_retries` | `2` | request 默认最大重试次数 |
| `request_retry_delay` | `1.0` | request 基础重试延迟 |
| `request_retry_http_codes` | `(429, 500, 502, 503, 504)` | 触发重试的 HTTP 状态码 |
| `request_retry_priority_adjust` | `-1` | 重试时优先级调整 |
| `request_retry_max_delay` | `60.0` | `Retry-After` 延迟上限 |
| `request_dedup_ttl` | `86400.0` | 请求指纹保留秒数；`0` 表示队列生命周期内永久 |
| `request_dedup_capacity` | `1_000_000` | 指纹表条目上限；超限先清过期、再按插入顺序淘汰；`0` 不限制 |
| `download_timeout` | `30.0` | 默认下载超时 |
| `user_agent` | `pcrawl/0.4` | 默认 User-Agent，也用于 robots.txt 匹配 |
| `trust_env` | `False` | 是否读取系统代理环境变量 |
| `shutdown_timeout` | `30.0` | process 模式优雅退出等待时间 |
| `worker_restart_limit` | `1` | process worker 异常退出后的重启次数；耗尽后抛 `WorkerError` |
| `robotstxt_obey` | `False` | 是否遵循 robots.txt |
| `robotstxt_cache_ttl` | `3600.0` | robots.txt 按 origin 缓存秒数 |
| `downloader_middlewares` | `()` | 下载器中间件声明 |
| `spider_middlewares` | `()` | Spider 中间件声明 |
| `spider_modules` | `()` | 扫描 spider 类的模块；只认项目 Settings，不读 `Spider.custom_settings` |
| `item_pipelines` | `()` | Item Pipeline 声明 |
| `resource_retries` | `3` | 单个 worker 连续打开会话失败（无资源 / 租约丢失）的重试上限 |
| `mp_start_method` | `spawn` | multiprocessing 启动方式 |
| `newspider_module` | `None` | `pcrawl genspider` 的目标包 |
| `log_enabled` | `True` | 关闭时使用 `NullHandler` |
| `log_file` | `None` | 日志文件；为空时写 stderr |
| `log_file_append` | `True` | `False` 时每次运行截断 |
| `log_format` | `%(asctime)s [%(name)s] %(levelname)s: %(message)s` | 可引用 `%(spider)s` |
| `log_dateformat` | `%Y-%m-%d %H:%M:%S` | 时间格式 |
| `log_encoding` | `utf-8` | 文件编码 |
| `log_level` | `INFO` | handler 级别 |
| `log_levels` | `{}` | 覆盖第三方 logger 级别 |
| `log_short_names` | `False` | 顶层包名缩写 |
| `log_stdout` | `False` | stdout 重定向到日志 |
| `log_install_root_handler` | `True` | 是否安装 root handler |
| `log_formatter` | `pcrawl.logformatter:LogFormatter` | crawled/dropped 日志格式 |
| `stats_interval` | `10.0` | `>0` 时按秒周期采样资源池、导出并输出统计；`0` 关闭 |
| `stats_exporters` | `()` | `StatsExporter` 实现的导入路径或类，周期调用 `export(stats)`，退出时再导出一次 |
| `process_stats_interval` | `2.0` | process worker 向父进程上报统计增量的间隔 |

## 已移除（0.3.0）

Redis 队列在 0.3.0 中被移除，进程模式固定使用 `multiprocessing.Manager` 共享内存队列。下列键仍能写入 `Settings`，但 `validate()` 在引擎启动前会抛 `ConfigError`：

| 已移除的键 | 报错提示 / 迁移方式 |
| --- | --- |
| `QUEUE_BACKEND` | 队列后端由执行模式决定；删除该键 |
| `REDIS_URL` | Redis 队列已在 0.3.0 移除；删除该键 |
| `REDIS_KEY` | Redis 队列已在 0.3.0 移除；删除该键 |
| `VISIBILITY_TIMEOUT` | 改用 `INFLIGHT_TIMEOUT` |

```python
# 迁移前
custom_settings = Settings(queue_backend="redis", redis_url="redis://localhost:6379/0")

# 迁移后：模式决定队列，进程模式的在途上限交给 inflight_timeout
custom_settings = Settings(workers=4, inflight_timeout=600.0)
```

## 已移除（0.4.0）

| 已移除的键 | 报错提示 / 迁移方式 |
| --- | --- |
| `MODE` / `PCRAWL_MODE` | 执行模式上移为 `CrawlerEngine(mode=...)` 或 CLI `--mode`；删除该键 |
| `PURSER_MODE` / `purser_mode` | 门面由 `start_resources(*, mode)` 返回，引擎按 (语法, 模式) 校验；删除该键 |

```python
# 迁移前
engine = CrawlerEngine(MySpider, settings={"PURSER_MODE": "local"})

# 迁移后：模式与门面都由调用点与 start_resources 决定
engine = CrawlerEngine(MySpider, mode="process")
```

## 并发参数的含义

`workers` 在所有模式中都表示“并发 runtime 数”，每个 runtime 是一个独立的采集循环：

| 模式 | 实际使用的字段 |
| --- | --- |
| `inline` | `workers`（单事件循环内的 runtime 协程数，`1` 即串行） |
| `thread` | `workers`（每个线程 1 个 runtime） |
| `process` | `workers`（每个进程 1 个 runtime） |

`workers` 不是 HTTP 连接池大小。`CONCURRENT_REQUESTS`、`CONCURRENCY` 作为兼容别名同样映射到 `workers`。

## 校验

`CrawlerEngine` 启动前调用 `settings.validate()`，以下情况直接报 `ConfigError`：

- `queue_order` 不在允许值内；
- `workers` / 重试次数 / 去重 TTL 与容量为负，或 `inflight_timeout <= 0`；
- `request_retry_max_delay < request_retry_delay`；
- `robotstxt_cache_ttl < 0`、`process_stats_interval <= 0`；
- `log_level` 不是合法级别，或 `stats_interval < 0`；
- 在设置里写了 `MODE` / `PCRAWL_MODE`，或写了上文“已移除（0.4.0）”“已移除（0.3.0）”中的键。

## 环境变量

| 变量 | 作用 |
| --- | --- |
| `PCRAWL_SETTINGS_MODULE` | 默认设置模块 |

`trust_env` 控制 httpx 是否读取 HTTP 代理相关环境变量，默认关闭。其他配置请通过设置模块或 `-s` 传入。

## CLI 覆盖

```bash
pcrawl crawl my-spider \
  --settings-module myproject.settings \
  -s WORKERS=16 \
  -s DOWNLOAD_TIMEOUT=10 \
  -s myplugin_batch=100
```

`-s` 的值先尝试 `true` / `false`，再用 `ast.literal_eval` 解析；失败则作为字符串。详见 [CLI](../reference/cli.md)。
