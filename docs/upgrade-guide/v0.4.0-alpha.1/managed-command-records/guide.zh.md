---
kind: upgrade-guide
description: 可选 managed-command 库写入的 Session 需要能够识别其必需记录的读取器。
---

# 读取 managed-command Session

[English](guide.md) | 中文

## 变更

可选的 `@deepseek-ai/dsh-managed-command` 库写入必需的 `managed-command/record` 事件。旧读取器会拒绝包含这些事件的 Session，而不是忽略其效果记账状态。不含托管记录的普通 Session 仍可读取。已发布的运行时配置不会自动启用此库。

托管日志恢复还要求正常完成 Session 恢复，并使用确切拥有该 Session 的持久化写入器。稳定的已恢复前缀不代表可以重复先前的命令。进程退出或所有者断开连接，不会使未解决或已放弃的命令变为完成。

准备事件与最终派发辅助接口由所属类提供：`SessionStore.prepareAppend(session, type, data)` 和 `LlmRuntime.createDispatchAdmission(signal)`，不增加插件根入口的构造器或函数导出。已消费或过期的准备事件报告 `SESSION_PREPARED_APPEND_CONFLICT`；向已封存恢复器提交输入报告 `MANAGED_COMMAND_RECOVERY_FINISHED`。持久化写入器拒绝保留既有 `SESSION_DURABLE_LOG_*` 代码与 `SessionDurableLogError` 名称，并通过 `HarnessError` 保留可选原始原因。完成通知控制器失去所属 Agent 时报告 `TOOL_CONTEXT_UNAVAILABLE`，不发布通知。

## 迁移

1. 在明确的组合中启用此库前，将所有可能打开这些 Session 的读取器更新至包含托管事件定义的版本。参见[库的要求](../../../../packages/core/managed-command/README.zh.md)。
2. 为含托管记录的 Session 保留该读取器。不要删除记录、将其标记为可忽略，也不要用旧读取器重新打开同一数据来绕过拒绝。
3. 请求根日志前，先正常完成 Session 恢复。将未解决的恢复视为可检查但尚未完成的工作；不要发起替代效果或虚构完成 cut。
4. 确认更新后的读取器能够打开普通 Session 并识别托管 Session。有效的完成 cut 允许文档规定的下一条命令流程；未解决的历史仍必须拒绝创建新日志。

此库检查点不会启用 shell/terminal 生产者集成、goal、子任务、公共控制器或经过完整验证的已安装运行时，也不保证约束后代进程。
