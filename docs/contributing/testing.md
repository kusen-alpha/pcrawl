# 测试与工程规范

## 测试布局

| 文件 | 覆盖 |
| --- | --- |
| `tests/test_settings.py` | 分层、别名、显式值与校验 |
| `tests/test_engine.py` | 语法 × 模式矩阵、双队列、回调、关闭、purser 门面校验 |
| `tests/test_spider_contract.py` | 双上下文字段对齐、`Caller` 语法约束、`SyncSpider` 跨模式与 inline 线程卸载 |
| `tests/test_queue_hardening.py` | 内存/共享内存队列的延迟 nack、心跳延期、超时回收、按 owner 回收、请求去重 |
| `tests/test_reliability.py` | 会话 Cookie、robots.txt、统计导出、丢弃钩子与信号、SIGINT 优雅关闭、崩溃恢复、按域名并发上限 |
| `tests/test_worker_supervisor.py` | 进程崩溃抛 `WorkerError`、按重启上限恢复 |
| `tests/test_throttle.py` | 按域名延迟、自动退避与并发上限 |
| `tests/test_custom_resource.py` | 自定义 `Resource` + adapter、跨模式类型恢复 |
| `tests/test_streaming_seed.py` | 任务流式灌入与背压 |
| `tests/test_commands.py` / `tests/test_cli.py` | 五个 CLI 命令、项目定位与 `-s` 覆盖 |
| `tests/test_feed.py` / `tests/test_log.py` | 结果导出与日志配置 |
| `tests/test_project.py` / `tests/test_spiderloader.py` | 配置查找与 spider 发现 |
| `tests/helpers.py` | 可被子进程导入的 Spider 类 |

## 运行

工作区约定用 purser 的虚拟环境（Python 3.10）执行测试，并清空环境里的默认 `addopts`：

```bash
# 全量
../purser/.venv/Scripts/python.exe -m pytest -o addopts=""

# 单文件 / 单用例
../purser/.venv/Scripts/python.exe -m pytest tests/test_engine.py -q -o addopts=""
../purser/.venv/Scripts/python.exe -m pytest tests/test_engine.py::test_process_mode_uses_shared_memory_queue_and_aggregates_stats -q -o addopts=""

# 不依赖 purser 的队列与配置测试
../purser/.venv/Scripts/python.exe -m pytest tests/test_settings.py tests/test_queue_hardening.py -q -o addopts=""

# 可靠性与进程 supervisor 套件
../purser/.venv/Scripts/python.exe -m pytest tests/test_reliability.py tests/test_worker_supervisor.py -q -o addopts=""
```

`pyproject.toml` 已配置：

```toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
testpaths = ["tests"]
pythonpath = [".", "../purser"]
```

`pytest-asyncio` 为 auto 模式，`async def` 测试不需要额外标记。自定义资源测试使用 `pytest.importorskip("purser...")`，未安装 purser 时跳过而不是失败。

## 编写进程模式测试

`spawn` 要求目标类可导入，因此：

- Spider 类放在模块顶层（通常 `tests/helpers.py`）；
- 不要在测试函数内定义 `Spider` 子类；
- 用 `CrawlerEngine(SpiderCls, mode="process")` 选择进程模式，而不是继承特殊的蜘蛛类；
- 使用小 `count` 和短 `idle_timeout`，避免测试等待；
- 需要验证子进程行为时，断言父进程可见的 `Stats` 与 `engine` 状态。

```python
# tests/helpers.py
class ProcessItemSpider(Spider):
    count = 12

    async def start_tasks(self, ctx=None):
        for index in range(self.count):
            yield Task(payload={"index": index})

    async def start_requests(self, task, ctx=None):
        yield Item(index=task.payload["index"], worker=ctx.worker_id)
```

```python
def test_process_mode_uses_shared_memory_queue_and_aggregates_stats():
    stats = CrawlerEngine(
        ProcessItemSpider, _fast_settings(workers=2), mode="process"
    ).run()

    assert stats["task_received"] == ProcessItemSpider.count
    assert stats["item_scraped"] == ProcessItemSpider.count
```

## 资源测试

- 简单资源用 purser 内置类型或 dict seed；
- 自定义类型必须同时定义 `Resource` 子类（其 dataclass 字段声明 `kind`）和指向它的 `ResourceAdapter`；
- 跨进程测试断言 `type(lease.resource).__name__`，而不是对象身份；
- 释放类测试要显式 `release_all()`，避免心跳任务悬挂。

```python
@dataclass
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource
```

## 本地 HTTP 与可靠性测试

- 需要真实 HTTP 的测试使用本地 `ThreadingHTTPServer`，不要访问公网；
- 可靠性套件用本地服务与短超时覆盖会话 Cookie、robots.txt、统计导出、`TASK_DROPPED` / `REQUEST_DROPPED`、SIGINT 优雅关闭与 worker 崩溃恢复，不依赖任何外部服务；
- 队列与在途回收测试直接使用共享内存队列，通过 `bind_owner` / `requeue_owner` 验证按 owner 回收，通过 `heartbeat` 验证期限延长；
- 测试结束关闭队列与引擎，避免后台线程/子进程残留。

## 静态检查

```bash
../purser/.venv/Scripts/python.exe -m ruff check .
```

Ruff 配置：

```toml
[tool.ruff]
line-length = 100
target-version = "py310"
```

当前没有强制格式化工具；改动保持与周围代码风格一致。

## 文档构建

```bash
pip install -e .[docs]
mkdocs build --strict
```

`--strict` 会把坏链接、缺失 nav 页面当作错误。新增文档后同时更新 `mkdocs.yml` 的 `nav`。

## 回归清单

修改 runtime / engine 时至少验证：

- [ ] 不实现 `start_resources` 或返回 `None` 时不启动 purser；
- [ ] `async` / `sync` 两种语法在 `inline`、`thread`、`process` 下都能跑通，含 `workers>1`；
- [ ] `inline` + `SyncSpider` 的钩子经 `asyncio.to_thread` 离开事件循环；
- [ ] `thread` / `process` 下 `SyncSpider` 钩子在 worker 线程/进程直接执行；
- [ ] 类创建期混用语法报 `TypeError`，引擎启动期复核报 `ConfigError`；
- [ ] 门面矩阵按格拒绝（`expects Purser` / `expects ThreadPurser` / `expects SyncPurser` 等）；
- [ ] `thread` 模式每个 worker 独立 Spider，`start_requests` / `parse` 的 `self` 不是父实例；
- [ ] `thread` 模式下跨线程入队的请求回调绑定到执行 worker；
- [ ] `thread` 的类/路径组件按 worker 实例化，显式实例共享符合文档；
- [ ] `process` 模式能导入 Spider、统计能汇总；
- [ ] 回调 / errback / 中间件 / 管道 / 导出器 / 信号接收器双向混用语法时抛 `SyntaxMismatch`；
- [ ] `sync` 回调返回 awaitable 时抛 `ConfigError`；
- [ ] `CloseSpider` 的 reason 能传到 `close_spider`；
- [ ] 在途条目按 `INFLIGHT_TIMEOUT` 回收，owner 已死亡时由 `requeue_owner` 立即回收；
- [ ] worker 崩溃后按 `worker_restart_limit` 重启，超过上限抛 `WorkerError`；
- [ ] `SIGINT` / `SIGTERM` / `SIGBREAK` 触发优雅关闭，`close_spider` 的 reason 为 `"shutdown"` 且在途条目被 `nack`；
- [ ] `on_task_dropped` / `on_request_dropped` 与 `TASK_DROPPED` / `REQUEST_DROPPED` 只触发一次。
