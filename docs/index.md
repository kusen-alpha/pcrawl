# pcrawl

<style>
.md-content .md-typeset h1 { display: none; }
</style>

<div class="pcrawl-hero">
  <img class="pcrawl-hero__logo" src="assets/logo.svg" alt="">
  <p class="pcrawl-hero__title">pcrawl</p>
  <p class="pcrawl-hero__tagline">原生支持 purser 资源租约的 Scrapy 风格采集运行时。<br>语法自选同步或异步，运行自选 inline / thread / process；<br>账号、代理和浏览器对象仍由你的 Spider 子类掌控。</p>
  <p class="pcrawl-hero__actions">
    <a class="md-button md-button--primary" href="getting-started/install/">开始使用</a>
    <a class="md-button" href="getting-started/quickstart/">第一个 Spider</a>
    <a class="md-button" href="reference/">API 参考</a>
  </p>
  <p class="pcrawl-hero__badges">
    <img src="https://img.shields.io/badge/version-0.4.0-009688" alt="版本 0.4.0">
    <img src="https://img.shields.io/badge/python-3.10%2B-009688" alt="Python 3.10+">
    <img src="https://img.shields.io/badge/license-MIT-009688" alt="MIT License">
  </p>
</div>

## 为什么用 pcrawl

<div class="grid cards" markdown>

-   :material-swap-horizontal:{ .lg .middle } __语法与模式两条轴__

    ---

    基类决定语法（`Spider` / `SyncSpider`），`CrawlerEngine(mode=...)`
    决定载体（inline / thread / process）；同一份业务代码可切换模式。

    [:octicons-arrow-right-24: 执行模式](guides/execution-modes.md)

-   :material-layers-outline:{ .lg .middle } __Task + Request 双队列__

    ---

    业务任务和 HTTP 请求分层建模、独立消费；请求积压不会阻塞任务转换。

    [:octicons-arrow-right-24: 任务与请求](guides/tasks-and-requests.md)

-   :material-key-chain-variant:{ .lg .middle } __框架托管资源租约__

    ---

    session 级租约自动获取、续租、归还；资源类型完全由用户定义。

    [:octicons-arrow-right-24: 资源会话](guides/resources.md)

-   :material-puzzle-outline:{ .lg .middle } __Scrapy 风格组件__

    ---

    Downloader Middleware、Spider Middleware、Item Pipeline、信号与统计，
    组件与蜘蛛同语法：异步蜘蛛用 `async def`，阻塞蜘蛛用 `def`。

    [:octicons-arrow-right-24: 中间件与 Pipeline](guides/components.md)

</div>

## 最小示例

```python title="spiders.py"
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

```bash
pcrawl startproject myproject
cd myproject
pcrawl genspider simple example.com
pcrawl crawl simple --json
```

## 文档地图

### 我是接入方

| 目标 | 入口 |
| --- | --- |
| 第一次跑通 | [安装](getting-started/install.md) → [第一个 Spider](getting-started/quickstart.md) |
| 选择执行模式 | [执行模式](guides/execution-modes.md) |
| 从数据库/API 灌任务 | [任务与请求](guides/tasks-and-requests.md) |
| 接账号、代理或浏览器 | [资源会话](guides/resources.md) |
| 写中间件或落库 | [中间件与 Pipeline](guides/components.md) |

### 我是运维/平台方

| 目标 | 入口 |
| --- | --- |
| 配置项目 settings | [配置分层](guides/configuration.md) |
| 多进程队列与崩溃恢复 | [队列与持久化](guides/queues.md) |
| 优雅关闭、重试与超时 | [关闭、重试与运维](guides/operations.md) |
| 接监控与日志 | [信号与统计](guides/observability.md) |
| 从 Scrapy 迁移 | [从 Scrapy 迁移](guides/migration.md) |

### 我是贡献者

| 目标 | 入口 |
| --- | --- |
| 查看签名与字段 | [参考](reference/index.md) |
| 理解引擎与 purser 集成 | [设计与内部](design/index.md) |
| 运行测试与合入门禁 | [测试与工程规范](contributing/testing.md) |

## 权威层级

源码是最终权威；[参考](reference/index.md)描述公开契约；指南与设计页解释语义，可能滞后于实现。行为冲突时按此顺序采信。

当前版本 `0.4.0`。
