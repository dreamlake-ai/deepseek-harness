---
kind: upgrade-guide
description: 可选 managed-command 库写入的 Session 需要能够识别其必需记录的读取器。
---

# 读取 managed-command Session

[English](guide.md) | 中文

## 变更

可选的 `@deepseek-ai/dsh-managed-command` 库写入必需的 `managed-command/record` 事件。旧读取器会拒绝包含这些事件的 Session，而不是忽略其效果记账状态。不含托管记录的普通 Session 仍可读取。已发布的运行时配置不会自动启用此库。

恢复要求正常完成 Session 恢复并使用所属写入器。恢复前缀绝不授权重放；进程退出或所有者断开不能完成未解决的工作。

使用所属类的 `SessionStore.prepareAppend(session, type, data)` 和 `LlmRuntime.createDispatchAdmission(signal)`。已消费或过期事件报告 `SESSION_PREPARED_APPEND_CONFLICT`；已封存恢复报告 `MANAGED_COMMAND_RECOVERY_FINISHED`。写入器拒绝通过 `HarnessError` 保留 `SESSION_DURABLE_LOG_*`、`SessionDurableLogError` 及原始原因。控制器失去所有者时报告 `TOOL_CONTEXT_UNAVAILABLE`，不发布通知。

## 迁移

1. 明确启用此库前，将这些 Session 的全部读取器更新至支持托管记录及参与者版本 1 和 2 的版本。参见[库的要求](../../../../packages/core/managed-command/README.zh.md)。
2. 为含托管记录的 Session 保留该读取器。不要删除记录、将其标记为可忽略，也不要用旧读取器重新打开同一数据来绕过拒绝。
3. 请求根日志前，先正常完成 Session 恢复。将未解决的恢复视为可检查但尚未完成的工作；不要发起替代效果或虚构完成 cut。
4. 确认更新后的读取器能恢复普通 Session、版本 1 的子代理及版本 2 的后续驻留。旧读取器必须拒绝版本 2。完成 cut 允许下一条命令流程；未解决的历史仍必须拒绝创建新日志。

5. Bash、PowerShell 或后台终端发送使用的自定义任务注册表必须实现 `startAdmitted(spec, signal)`。基础提供者会拒绝不支持的准入，不会调用同步 `start`。进程创建、连接和终端输入必须保留在获准的 starter 内。仅在调用者仍有效，且 `JobError` 带有 `ordinaryNoEffect: true` 和 `JOB_LIMIT_REACHED` 或 `JOB_CONTROLLER_UNAVAILABLE` 时，前台 shell 调用才回退；未分类的拒绝和未知启动结果都不允许重发。
6. 服务附着 shell 调用的注册表必须支持 `trackCollection(id, exactAgent, toolCall)`。工具在移除前登记收集，不等待自身尚未产生的结果；注册表与准入持有者负责等待已提交结果及持久确认。保留已发布通知，不得把晋升时的部分输出算作收集。

托管目标要求汇合驱动器、确切归属的变更及获准的延迟输入。普通目标不变。子参与不保证约束后代进程。

子准入要求确切工具归属、汇合写入器与返回回执，并保留不确定性。普通委派不变；参见[子代理所有者](../../../../packages/subagent/subagent/README.zh.md)。

首次驻留保留必需的 `managed-command/participant` 版本 1。同一命令内的一次后续驻留写入必需的版本 2，绑定已结清的前序驻留、两次返回确认及先前子前缀摘要；参见[兼容性记录](../../../persistence-changes/2026-12-25-managed-child-followup.zh.md)。使用管理器拥有的 `completionOf(binding)` 绑定已正常恢复的子代理。返回但未完成仍是未解决。前台记账默认仅覆盖根。

使用当前服务与已恢复写入器绑定 `children: { runtime, participants }`，不能只提供 ID。子模型与工具共享根命令；子作业与目标被拒绝。运行时上下文需要最终确切消息准入，不能以 `source.kind` 授权。[直接子绑定](../../../../packages/core/managed-command/README.zh.md#direct-child-agents)规定确认、汇合及停止行为。已安装资格验证仍是独立事项。
