# 设计概览

这一部分解释 pcrawl 为什么这样拆分，以及哪些边界是刻意保留的。

## 阅读顺序

1. [整体架构](architecture.md)：引擎、worker、队列、会话如何协作；
2. [资源后端](resource-backends.md)：历史设计，已被下面的 purser 原生集成取代；
3. [purser 原生集成](purser-native-integration.md)：已实施的包装层剥离设计；
4. 指南中的 [执行模式](../guides/execution-modes.md) 与 [资源会话](../guides/resources.md)：使用层面的约束。

## 设计目标

| 目标 | 体现 |
| --- | --- |
| Scrapy 形状、低学习成本 | `start_requests` / `parse` / `Request` / `Response` / 中间件 / Pipeline |
| 任务与请求分离 | `Task` 只存业务字段，HTTP 工作全部在 `Request` |
| 资源与采集解耦 | pcrawl 托管 purser 租约，不定义账号、浏览器、代理对象 |
| 模式可切换 | 同一份 Spider 可在 inline / thread / process 运行，切换不改业务代码 |
| 语法可选 | `Spider` 写异步钩子，`SyncSpider` 写阻塞钩子，能力对等 |
| 无资源也能用 | 不实现 `start_resources` 时不启动 purser，不依赖它 |
| 可运维 | 双队列、in-flight 心跳与超时回收、统计与信号、显式关闭流程 |

## 刻意不做

- **不内置浏览器/账号/代理实现**：这些属于 Spider 或独立库；
- **不自动应用代理字段**：默认下载器只处理 URL、方法、头、body 和超时；
- **不内置编排**：进程 supervisor 只按 `worker_restart_limit` 做有限重启，长期容错交给外部编排；
- **不做分布式追踪**：信号与统计是进程内原语，跨进程汇总有限；
- **不提供结果持久化**：Item Pipeline 由用户实现；
- **不做动态扩缩容**：worker 数在启动时确定。

## 核心不变量

1. 语法只由基类决定（`Spider` / `SyncSpider`），模式只由 `CrawlerEngine(mode=...)` / `--mode` 决定，没有任何配置能覆盖两者；
2. 资源只存在于 purser 与 Spider 代码中，`Task` / `Request` 不携带资源；
3. 不实现 `start_resources` 或返回 `None` 时不会启动 purser；
4. `start_resources` 返回的门面与 (语法, 模式) 不匹配时启动失败，而不是静默降级；
5. 会话租约由 Spider 在 `open_session(ctx)` 中通过 purser 原生 API 获取，框架在 `close_session` 之后统一释放；没有请求级租约；
6. `process` 模式的 Spider、资源类、回调必须可导入；
7. 队列只做存储，重试与优先级策略在 runtime；
8. `thread` / `process` 的每个 `WorkerRuntime` 拥有独立 Spider，队列、统计和信号共享；派生 Request 不绑定 worker。

## 取舍

| 取舍 | 原因 | 代价 |
| --- | --- | --- |
| 双队列轮转 | 防止任务生成阶段饿死请求 | 调度逻辑比单队列复杂 |
| 每 worker 一份组件实例（类/路径声明） | 避免进程/线程间共享可变状态 | 组件初始化成本按 worker 放大；显式实例仍会被复用 |
| purser 原生对象 | 与单独使用 purser 完全一致 | 需要理解 purser 的租约与异常语义 |
| 默认 `spawn` | Windows 兼容、状态干净 | 启动慢，要求可导入 |
| 无资源路径 | 普通 HTTP 采集零依赖 | 需要资源时由用户自建 purser |

## 扩展点

| 需求 | 扩展位置 |
| --- | --- |
| 新队列后端 | 实现 `TaskQueue` / `RequestQueue` |
| 新资源后端 | purser 仓库；pcrawl 侧只同步 `purser_support.py` |
| 新资源类型 | `Resource` 子类 + `ResourceAdapter` |
| 请求改造 | 下载器中间件 |
| 任务/Item 改造 | Spider 中间件 / Pipeline |
| 生命周期观测 | 信号、`Stats`、日志 |
