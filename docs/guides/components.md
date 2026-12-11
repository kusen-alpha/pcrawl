# 中间件与 Pipeline

pcrawl 提供三类可插拔组件，全部通过 `Settings` 声明，每个 worker 启动时实例化一次：

| 组件 | 设置项 | 处理对象 | 执行顺序 |
| --- | --- | --- | --- |
| 下载器中间件 | `downloader_middlewares` | `Request` / `Response` / 下载异常 | 请求正序，响应与异常逆序 |
| Spider 中间件 | `spider_middlewares` | `Task` / `Item` | 正序 |
| Item Pipeline | `item_pipelines` | `Item` | 正序 |

!!! note "每个 worker 一份实例"
    以类路径字符串或类声明时，每个 `WorkerRuntime` 启动时实例化一次；`thread` / `process`
    的每个 worker 独立，`inline` 的多个 runtime 也各自一份。直接传组件实例时
    会原样复用：`thread` 模式下该实例被所有 worker 共享，需要隔离请改用类/路径声明。

组件属于“用户代码”，必须与蜘蛛语法一致：`Spider` 的组件写 `async def`，`SyncSpider` 的组件写 `def`，双向交叉都会报 `SyntaxMismatch`。中间件与管道在构造时校验、统计导出器在启动时校验，运行期 `Caller` 再兜底；该异常永远致命，不会被当成普通组件错误忽略。

## 声明方式

三种写法等价，都支持“类路径字符串 / 类 / 实例”：

```python
from pcrawl import Settings, Spider


class ComponentSpider(Spider):
    name = "components"

    custom_settings = Settings(
        downloader_middlewares={
            "myproject.middlewares.ProxyMiddleware": 100,
            "myproject.middlewares.RetryLogMiddleware": 200,
        },
        spider_middlewares=[
            "myproject.middlewares.RouteMiddleware",
        ],
        item_pipelines={
            "myproject.pipelines.CleanPipeline": 100,
            "myproject.pipelines.JsonlPipeline": 200,
        },
    )
```

也接受序列或 `(组件, 优先级)` 对：

```python
settings = Settings(
    item_pipelines=[
        ("myproject.pipelines.CleanPipeline", 100),
        ("myproject.pipelines.JsonlPipeline", 200),
    ]
)
```

规则：

- **数值小的先执行**；
- 映射按优先级排序，序列中未写优先级的项按出现顺序补 `0, 1, 2...`；
- 字符串通过 `load_object` 导入，格式为 `module:qualname` 或 `module.qualname`；
- 类是工厂：有 `from_settings(settings)` 就调用它，否则调用无参构造；
- 实例原样使用。

### 类型标注

`pcrawl` 导出四个 `runtime_checkable` Protocol，可用于标注或 `isinstance` 检查：

| Protocol | 必需成员 | 声明设置项 |
| --- | --- | --- |
| `DownloaderMiddleware` | `process_request`、`process_response` | `downloader_middlewares` |
| `SpiderMiddleware` | `process_task`、`process_item` | `spider_middlewares` |
| `ItemPipeline` | `process_item` | `item_pipelines` |
| `StatsExporter` | `export(stats)` | `stats_exporters` |

Protocol 只约束最小签名；`open` / `close` / `process_exception` / `make` / `from_settings` 等钩子仍是可选的，运行时按存在性调用。实现类需要真正定义表中成员才能通过 `isinstance` 检查，空类不算。`StatsExporter` 由引擎按 `STATS_INTERVAL` 周期调用，签名与导出时机见 [Python API 的 StatsExporter 一节](../reference/api.md#statsexporter)。

## 下载器中间件

```python
from pcrawl import Request, Response


class HeaderMiddleware:
    def __init__(self, settings):
        self.timeout = settings.download_timeout

    async def open(self):
        """worker 启动时调用，可省略。"""

    async def process_request(self, request: Request, spider, ctx):
        account = ctx.user.get("account")
        if account:
            request.headers["X-Account-Id"] = account["id"]
        return None

    async def process_response(self, request, response: Response, spider, ctx):
        if response.status == 403:
            return request.copy(dont_filter=True)  # 交给队列重新调度
        return response

    async def process_exception(self, request, exc, spider, ctx):
        return None  # 返回 None 表示不处理，异常继续向上抛

    async def close(self):
        """worker 关闭时调用，逆序执行。"""
```

`process_request` 的返回值：

| 返回 | 行为 |
| --- | --- |
| `None` | 继续下一个中间件，全部返回 `None` 后真正发起 HTTP |
| `Response` | 短路下载，直接进入响应链 |
| `Request` | 放弃当前请求，把新请求放回队列 |

`process_response` / `process_exception` 返回 `Response`、`Request` 或 `None`（保持当前值）。异常链里返回 `Request` 会重新入队，返回 `Response` 表示已恢复。

钩子签名支持带或不带 `ctx`；是否 `async` 由蜘蛛语法决定。

资源不是请求级数据：租约与本地状态放在 `ctx.session.leases` / `ctx.session.user`，请求本身只带自己的字段。中间件签名带 `ctx` 时可直接用 `ctx.purser.get_pool(name)`（异步）或 `ctx.purser.pool(name)`（阻塞）或读取 `ctx.session`；不要把资源实体塞进 `request.meta`，入队序列化无法保留它。

cookie 同样是会话级状态：下载器在发起请求前把 `ctx.session.cookies` 合并进 `Cookie` 头，并把响应的 `Set-Cookie` 写回同一个 jar，中间件无需重复处理。`response.cookies` 是本次响应的原始 `Set-Cookie` 头字符串元组，适合在 `process_response` 里做登录态/风控判定；它不包含会话此前累积的 cookie，需要累积值请读 `ctx.session.cookies`。

代理：`HttpDownloader` 识别 `Request.meta["proxy"]`，按代理地址复用独立的 httpx client，请求结束不会销毁连接池；`meta["timeout"]` 覆盖下载超时。整体替换下载器用 `DOWNLOADER` 设置（实例、类或工厂，需提供 `fetch(request)` / `close()` 与可写 `cookies`），浏览器自动化请放在 `open_session` 里完成。传入实例时所有 worker 共享同一个对象；下载器带会话级状态（如 cookie jar），多 worker 场景应传类或工厂，让每个 worker 得到独立实例。

## Spider 中间件

以下示例跟随上文 `Spider`（异步语法）；`SyncSpider` 下把同样的钩子写成普通 `def`。

```python
class RouteMiddleware:
    async def process_task(self, task, spider, ctx):
        task.route = task.payload.get("route", task.route)
        return task

    async def process_item(self, item, spider, ctx):
        item["source"] = spider.name
        return item
```

- 返回 `None` 表示保留当前对象；
- `process_task` 在 `start_requests` 之前执行，适合补充路由、清洗 payload；
- `process_item` 在 Pipeline 之前执行，适合补充公共字段。

每个 task 的 `start_requests` 抛出的 `IgnoreRequest` 会把 task 计为 `task_ignored` 并 ack；请求阶段的 `IgnoreRequest` 计为 `request_ignored`。

## Item Pipeline

以下示例跟随上文 `Spider`（异步语法）；`SyncSpider` 下把同样的钩子写成普通 `def`。

```python
import json
from pathlib import Path


class CleanPipeline:
    async def open_spider(self, spider):
        self.seen = set()

    async def process_item(self, item, spider, ctx):
        item["title"] = (item.get("title") or "").strip()
        return item

    async def close_spider(self, spider):
        pass


class JsonlPipeline:
    def __init__(self, path: str):
        self.path = Path(path)

    @classmethod
    def from_settings(cls, settings):
        return cls(settings.get("output_path", "items.jsonl"))

    async def open_spider(self, spider):
        self.file = self.path.open("a", encoding="utf-8")

    async def process_item(self, item, spider, ctx):
        self.file.write(json.dumps(dict(item), ensure_ascii=False) + "\n")
        self.file.flush()
        return item

    async def close_spider(self, spider):
        self.file.close()
```

- `process_item` 返回 `Item` 或 `Mapping`（会自动转成 `Item`）；返回 `None` 保留原对象；
- `open_spider` / `close_spider` 每个 worker 各调用一次，`close_spider` 逆序；
- 抛异常会让当前 item 失败并向上抛，没有内置的 drop 语义；
- 写文件需要自行 `flush`，框架不保证进程退出前的缓冲行为。

## 何时用中间件、何时用 Spider 钩子

| 需求 | 推荐位置 |
| --- | --- |
| 注入代理、签名、请求头，或替换请求 | 下载器中间件 `process_request` |
| 统一处理 403/429、重试判定 | 下载器中间件 `process_response` |
| 解析前补充 task 路由、数据 | Spider 中间件 |
| 落库、写文件、去重、格式转换 | Item Pipeline |
| 会话级登录、浏览器上下文 | `open_session` / `close_session` |
| 任务级失败记录 | `Spider.on_task_error` |
| 丢弃的 task / 请求做死信或告警 | `Spider.on_task_dropped` / `Spider.on_request_dropped` |
| 定期把统计数据推到外部系统 | `StatsExporter`（`stats_exporters`） |
