# 第一个 Spider

## 1. 建项目

```bash
pcrawl startproject myproject
cd myproject
```

生成的 `myproject/` 包里有 `settings.py`、`items.py`、`pipelines.py`、`middlewares.py` 和 `spiders/`，`pcrawl.cfg` 指向 `myproject.settings`。

## 2. 写一个 Spider

```bash
pcrawl genspider simple example.com
```

也可以在 `myproject/spiders/simple.py` 里手写：

```python title="myproject/spiders/simple.py"
from pcrawl import Item, Response, Spider


class SimpleSpider(Spider):
    name = "simple"
    start_urls = ("https://example.com/",)

    async def parse(self, response: Response):
        yield Item(
            url=response.url,
            status=response.status,
            title=response.css("title::text").get("").strip(),
        )
```

`start_urls` 会走完整默认链路：基类 `start_tasks` 把每个 URL 变成 `Task(payload={"url": url})`，基类 `start_requests` 再把任务变成 `Request`。

## 3. 运行

CLI 在项目任意子目录都能运行，向上查找 `pcrawl.cfg`：

```bash
pcrawl list
pcrawl crawl simple --workers 4 --json
```

Python：

```python
from pcrawl import CrawlerEngine
from spiders import SimpleSpider

stats = CrawlerEngine(SimpleSpider, {"workers": 4}).run()
print(stats["item_scraped"])
````run()` 阻塞到所有 worker 结束，返回聚合后的统计字典。CLI 的 `--json` 会把它完整打印出来。

需要按次向 Spider 传参时（例如动态起始 URL），用 `spider_args`，参数写入 Spider 实例；`thread` / `process` 模式下每个 worker 的新实例收到同一份参数：

```python
stats = CrawlerEngine(
    SimpleSpider,
    {"workers": 4},
    spider_args={"start_urls": ("https://example.com/?page=2",)},
).run()
```

一个成功请求的统计大致是：

```json
{
  "item_scraped": 1,
  "request_received": 1,
  "request_succeeded": 1,
  "task_received": 1,
  "task_succeeded": 1
}
```

## 4. 不需要 HTTP 的采集

`start_requests(task, ctx)` 可以直接产出 `Item`，也可以继续产出后续 `Task`：

```python
from pcrawl import Item, Spider, Task


class LocalSpider(Spider):
    name = "local"

    async def start_tasks(self, ctx=None):
        for index in range(100):
            yield Task(payload={"row": index})

    async def start_requests(self, task, ctx=None):
        row = task.payload["row"]
        yield Item(index=row, worker=ctx.worker_id)
```

这条路径不创建下载器请求，但 Task 队列、重新入队、Pipeline 和统计仍然生效。

## 5. 换一种语法或执行模式

语法由基类决定：需要 `async def` / `await` 时继承 `Spider`，纯阻塞逻辑继承 `SyncSpider`。模式由调用点决定：

```bash
pcrawl crawl simple --mode thread --workers 4
```

```python
from pcrawl import CrawlerEngine

stats = CrawlerEngine(SimpleSpider, mode="thread", settings={"workers": 4}).run()
```

同一个 Spider 可以在 `inline` / `thread` / `process` 间切换，业务代码不用改。三种模式都只在本机运行；`process` 模式的任务与请求队列由 `multiprocessing.Manager` 的共享内存承载，不需要任何外部服务。语法与模式的组合细节见 [执行模式](../guides/execution-modes.md)。

## 下一步

- 从数据库、文件或 API 灌任务：[任务与请求](../guides/tasks-and-requests.md)
- 用账号、代理或浏览器：[资源会话](../guides/resources.md)
- 写中间件、Pipeline、落库：[中间件与 Pipeline](../guides/components.md)
