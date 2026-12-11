# 贡献概览

pcrawl 的目标是保持小的核心与清晰的边界。提交改动前，请先确认它属于框架能力，而不是某个具体业务的资源实现。

## 开发环境

```bash
# 建议与 purser 同级存放
pip install -e ../purser
pip install -e .[dev]
```

要求 Python 3.10+。工作区约定用 purser 的虚拟环境（`../purser/.venv`，Python 3.10）执行测试与工具。

## 常用命令

```bash
../purser/.venv/Scripts/python.exe -m pytest -o addopts=""
../purser/.venv/Scripts/python.exe -m pytest tests/test_engine.py -q -o addopts=""
../purser/.venv/Scripts/python.exe -m ruff check .
../purser/.venv/Scripts/python.exe -m mkdocs serve -a 127.0.0.1:8001
```

`pytest` 的 `pythonpath` 已包含 `../purser`，无需额外设置 `PYTHONPATH`；`-o addopts=""` 用于清空环境中的默认 addopts。文档依赖通过 `.[docs]` 安装。

## 代码约定

- 目标 Python 3.10，行宽 100；
- 语法与模式保持正交：钩子形态由 `Spider` / `SyncSpider` 基类决定，执行模式只来自 `CrawlerEngine(mode=...)` 与 CLI `--mode`；
- 框架调用用户代码统一走 `utils.Caller`，只保留 `ctx` / `context` 一层参数嗅探；不要重新引入 `maybe_await` 式的双态辅助；
- 新增配置项必须进入 `Settings` 字段并补 `validate()`，Scrapy 别名按需加入 `_ALIASES`；
- 资源池统一在 `start_resources(*, mode)` 中通过 purser 原生 API 创建，门面矩阵见 `purser_support.py`；`Task` / `Request` 只携带可序列化字段；
- 进程模式新增的类必须可在模块顶层导入（`spawn` 会重新导入）；
- 不新增覆盖执行模式的配置，也不给已退役的语法/门面保留别名。

## 改动范围

| 改动 | 需要同步 |
| --- | --- |
| 新公开类/函数 | `pcrawl/__init__.py`、本参考文档 |
| 新配置项 | `Settings`、校验、配置参考、测试 |
| 新队列实现 | `queue.py`、`CrawlerEngine` 的队列构造与 process 模式共享配置（`*_from_config`） |
| 新资源后端 | purser 仓库；pcrawl 侧只同步 `purser_support.py` 的校验与 worker 连接、设计文档 |
| 行为修复 | 回归测试，必要时更新指南 |

## 文档

文档使用 MkDocs Material：

```bash
pip install -e .[docs]
mkdocs serve -a 127.0.0.1:8001
mkdocs build --strict
```

- 内部链接使用相对路径（`../guides/...`）；
- 示例必须能对应现有 API，不要展示不存在的参数；
- `process` 示例要标注前置条件：只在本机运行，队列由 `multiprocessing.Manager` 共享内存承载，类与回调必须可在模块顶层导入；
- 行为未实现的字段不要写成已生效。

## 提交前检查

- [ ] `pytest` 通过；
- [ ] `ruff check .` 通过；
- [ ] `mkdocs build --strict` 通过；
- [ ] 新增/修改的行为有测试或明确说明；
- [ ] 没有把业务对象、凭据或环境路径写进核心代码与文档。
