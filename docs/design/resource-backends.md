# 资源后端（历史设计）

> **状态：已移除。** 本文记录的 `ResourceBackend`、`PurserRuntime`、`LeaseHandle`、`ManagedPool`、`RemotePool`、`ResourceManager` 等抽象已从代码中整体删除，仅作设计档案保留。当前契约见 [语法与执行模式](syntax-and-modes.md) 与 [资源会话](../guides/resources.md)。

## 当时要解决的问题

早期 pcrawl 在 purser 之上包了一层“资源后端”：由引擎按模式选择内嵌或本地后端，再把租约、池和资源对象统一包装成 pcrawl 自己的类型。动机是让 Spider 只面对一套接口，与 purser 的具体实现解耦。

## 为什么删除

这层包装没有带来爬虫领域的独立概念，只是在给 purser 的概念改名和加态：

- 池、租约、归还结果（`UsageOutcome`）都是 purser 的原生形状，包装后用户仍需理解 purser；
- 引擎被迫承担资源等待、续租与类型恢复，和 purser 的职责重叠；
- 跨进程时包装层还要维护自己的 IPC 与句柄缓存，出错点比直接用 purser 更多。

## 现在的做法

- `start_resources(*, mode)` 由用户直接构造与 (语法, 模式) 对应的门面并返回；pcrawl 只校验、启动与关闭；
- worker 通过 `ctx.purser` 使用原生池与租约，`ctx.session.leases` 中的租约由框架在会话结束时释放；
- 异常识别只做三组映射：无资源、租约丢失、用量到顶；
- 进程模式通过 `PurserHandoff` 传递调度地址与池清单，worker 用官方 `worker(...)` 入口连接。

细节见 [purser 原生集成](purser-native-integration.md)。
