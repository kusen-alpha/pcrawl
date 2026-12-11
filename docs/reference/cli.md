# CLI

安装后提供 `pcrawl` 命令，等价入口为 `python -m pcrawl`。

```bash
pcrawl --version
pcrawl startproject NAME [DIR]
pcrawl genspider NAME DOMAIN [--force]
pcrawl crawl NAME [options]
pcrawl list [options]
pcrawl settings [--get NAME] [--spider NAME]
```

## 项目定位

`genspider`、`crawl`、`list`、`settings` 需要处于 pcrawl 项目中。判定顺序：

1. `--settings-module MODULE`；
2. 环境变量 `PCRAWL_SETTINGS_MODULE`；
3. 从当前目录向上查找 `pcrawl.cfg`，读取 `[settings] default`。

找到项目根后会被追加到 `sys.path`，因此可以在项目子目录执行命令。三者都没有时命令返回 `1`，stderr 输出 `not inside a pcrawl project ...`。

`startproject` 不要求项目，可在任意空目录运行。

## `pcrawl startproject`

```bash
pcrawl startproject myproject
pcrawl startproject myproject src/myproject
```

生成 Scrapy 风格布局：

```text
myproject/
├── pcrawl.cfg              # [settings] default = myproject.settings
└── myproject/
    ├── __init__.py
    ├── settings.py         # NAME / SPIDER_MODULES / NEWSPIDER_MODULE
    ├── items.py
    ├── pipelines.py
    ├── middlewares.py
    └── spiders/
        └── __init__.py
```

默认目录名与项目名相同；第二个参数可指定其他目录。项目名必须是合法 Python 标识符；目标 `pcrawl.cfg` 已存在或项目名与已安装模块冲突时返回 `1`。

## `pcrawl genspider`

```bash
cd myproject
pcrawl genspider myspider example.com
```

在 `NEWSPIDER_MODULE` 指向的包内生成 `<name>.py`，类名由 spider 名转驼峰并追加 `Spider`：

```python
from pcrawl import Spider


class MyspiderSpider(Spider):
    name = "myspider"
    start_urls = ("https://example.com",)

    async def parse(self, response, ctx=None):
        return None
```

- 目标文件已存在时返回 `1`；`--force` 覆盖。
- 未配置 `NEWSPIDER_MODULE` 时返回 `1`。
- 传入 `https://example.com` 会自动去掉协议前缀。

## `pcrawl crawl`

| 参数 | 说明 |
| --- | --- |
| `NAME` | 位置参数，`SPIDER_MODULES` 中注册的 spider 名 |
| `-a NAME=VALUE` | 向 Spider 构造传参，可重复；写入实例属性，规则与 `-s` 相同 |
| `--mode {inline,thread,process}` | 执行模式（默认 `inline`）；语法由蜘蛛基类决定 |
| `--workers N` | 各模式的 runtime 数（协程/线程/进程） |
| `--keep-alive` | worker 队列空时保持常驻 |
| `-O PATH` / `--output PATH` | 导出抓取结果到文件（覆盖写，等价 `FEED_OUTPUT=...` + `FEED_APPEND=False`） |
| `-o PATH` / `--output-append PATH` | 追加到导出文件（`FEED_OUTPUT=...` + `FEED_APPEND=True`） |
| `--loglevel LEVEL` / `--log-level LEVEL` | 日志级别（等价 `-s LOG_LEVEL=LEVEL`） |
| `--logfile PATH` | 写入日志文件（等价 `-s LOG_FILE=PATH`） |
| `--nolog` | 关闭日志（`LOG_ENABLED=False`） |
| `--settings-module MODULE` | 项目设置模块 |
| `-s KEY=VALUE` / `--set KEY=VALUE` | 覆盖单个配置，可重复 |
| `--json` | 最终统计以 JSON 输出 |

`-O` 与 `-o` 互斥；文件名后缀决定默认格式（`.jsonl` / `.json` / `.csv`），可用 `-s FEED_FORMAT=...` 显式覆盖。相关字段见 [配置项](configuration.md)。

### 覆盖优先级

```
default_settings.py 默认值
  → settings 模块
  → Spider.custom_settings
  → 引擎 settings / CLI 参数与 -s
```

CLI 参数与 `-s` 位于最高层：

```bash
pcrawl crawl my-spider \
  --settings-module myproject.settings \
  --mode thread \
  --workers 8 \
  -s DOWNLOAD_TIMEOUT=20 \
  -s USER_AGENT='mybot/1.0' \
  -s INFLIGHT_TIMEOUT=600 \
  -s REQUEST_RETRY_HTTP_CODES='(429, 503)' \
  --json
```

`-s` 的值解析规则：

1. 忽略大小写后等于 `true` / `false` → `bool`；
2. 尝试 `ast.literal_eval`，支持数字、字符串、元组、列表、字典等 Python 字面量；
3. 都失败则按原字符串保存。

`-a` 的 `VALUE` 使用同一套解析规则，参数最终进入 `CrawlerEngine(spider_args=...)`，写入 Spider 实例属性：

```bash
pcrawl crawl my-spider -a region=sh -a page_limit=20 -a start_urls="('https://example.com/?p=2',)"
```

命令行日志开关优先于同名的 `-s`：`--loglevel` 会同时设置 `LOG_LEVEL` 和 `LOG_ENABLED=True`；`--nolog` 会清空 `LOG_FILE` 并关闭日志。

### Spider 发现

`crawl` 按注册名查找 spider，名字来自项目 Settings 的 `SPIDER_MODULES`：

```python title="myproject/settings.py"
SPIDER_MODULES = ["myproject.spiders"]
```

- 每个模块会被递归导入，包内子模块也会扫描。
- 只注册定义在该模块中、且类属性 `name` 非空的 `Spider` 子类；re-export 的类和没有类级 `name` 的类不会注册。
- 同名 spider 后加载的类生效，并发出 `UserWarning`。
- 发现只读取项目 Settings，不读取 `Spider.custom_settings`。
- 未知名字返回 `1`，stderr 输出 `Spider not found: <name>`。

## `pcrawl list`

列出已注册的 spider 名，按字母排序、每行一个：

```bash
pcrawl list
```

未配置 `SPIDER_MODULES` 时输出为空。`list` 同样接受 `--settings-module` 与 `-s/--set`。

## `pcrawl settings`

查看合并后的配置（项目 Settings，会话内 `-s` 同样生效）：

```bash
pcrawl settings                          # 全量输出 key = value
pcrawl settings --get LOG_LEVEL          # 原始值
pcrawl settings --getint WORKERS
pcrawl settings --getbool KEEP_ALIVE
pcrawl settings --getfloat IDLE_TIMEOUT
pcrawl settings --getlist SPIDER_MODULES
pcrawl settings --spider myspider --getint WORKERS   # 叠加 Spider.custom_settings
```

`--get*` 可一次给出多个名字；未知 spider 返回 `1`。若 Spider 仍定义旧 `settings` 属性，返回 `1` 并提示改用 `custom_settings`。

## 输出

默认输出一行：

```text
pcrawl finished: {'task_received': 10, 'item_scraped': 10, ...}
```

`--json` 输出缩进、排序后的 JSON，其中包含 `log_count/<LEVEL>` 计数：

```json
{
  "item_scraped": 10,
  "log_count/INFO": 2,
  "request_received": 10,
  "request_succeeded": 10,
  "task_received": 10,
  "task_succeeded": 10
}
```

日志由 `pcrawl.log.configure_logging` 按 `LOG_*` 配置安装 handler；默认写入 stderr，设置 `LOG_FILE` 后写入文件。详见 [可观测性](../guides/observability.md)。

## 退出码

| 码 | 场景 |
| --- | --- |
| `0` | 运行结束（包括 `CloseSpider` 主动关闭）或 `list/settings` 成功 |
| `1` | `UsageError`/`ConfigError`/导入失败：缺项目、未知 spider、目标已存在、非法名字、非法配置 |
| `2` | 参数错误（argparse） |
| 其他非零 | 未捕获异常，traceback 写入 stderr |

## Windows / 进程模式

`process` 模式使用 `spawn` 启动子进程，会重新导入主模块。通过 CLI 运行时 Spider 类必须位于可导入模块顶层；不要定义在 `__main__` 或函数内部。

## 示例

```bash
# 新项目
pcrawl startproject myproject
cd myproject
pcrawl genspider example example.com
pcrawl list
pcrawl crawl example --json

# 多进程单机扩展：--mode process 使用共享内存队列
pcrawl crawl store-spider \
  --mode process \
  --workers 8

# 常驻 worker，等待外部投递任务
pcrawl crawl worker-spider --keep-alive

# 日志文件
pcrawl crawl example --logfile run.log --loglevel DEBUG
```

Python 内等价调用：

```python
from myproject.spiders import MySpider
from pcrawl import CrawlerEngine, configure_logging

engine = CrawlerEngine(MySpider, {"workers": 4})
configure_logging(engine.settings)
stats = engine.run()
```

`CrawlerEngine` 的第一个参数是 Spider 类或实例；CLI 只接受 `SPIDER_MODULES` 中注册的名字，不接受导入路径。

## 在 Python 脚本中调用 CLI

需要完整的命令行行为（项目定位、参数解析、退出码、`-a` 传参）时，用 `pcrawl.cmdline.execute`，对应 Scrapy 的 `scrapy.cmdline.execute`：

```python
from pcrawl.cmdline import execute

execute(["pcrawl", "crawl", "example", "-a", "region=sh", "--json"])
```

`argv` 与 `sys.argv` 同形（含程序名）；省略时读取 `sys.argv`。命令结束时抛出带退出码的 `SystemExit`，与 `pcrawl` 命令一致。

Windows 下如果这次运行会创建子进程（`process` 模式，或 `process` 模式的 purser 门面等 `spawn` 场景），必须把 `execute(...)` 放进 `if __name__ == "__main__":` 保护。`spawn` 会重新导入主脚本，没有保护时子进程会在导入阶段重跑整个 CLI，表现为调度器等待超时：

```python
from pcrawl.cmdline import execute

if __name__ == "__main__":
    execute(["pcrawl", "crawl", "example"])
```
