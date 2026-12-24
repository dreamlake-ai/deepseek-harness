---
kind: upgrade-guide
description: 可选 managed-command 库写入的 Session 需要能够识别其必需记录的读取器。
---

# 读取 managed-command Session

[English](guide.md) | 中文

## 变更

可选的 `@deepseek-ai/dsh-managed-command` 库写入必需的 `managed-command/record` 事件。旧读取器会拒绝包含这些事件的 Session，而不是忽略其效果记账状态。不含托管记录的普通 Session 仍可读取。已发布的运行时配置不会自动启用此库。

托管日志恢复还要求正常完成 Session 恢复，并使用确切拥有该 Session 的持久化写入器。稳定的已恢复前缀不代表可以重复先前的命令。进程退出或所有者断开连接，不会使未解决或已放弃的命令变为完成。

使用所属类的 `SessionStore.prepareAppend(session, type, data)` 和 `LlmRuntime.createDispatchAdmission(signal)`。已消费或过期事件报告 `SESSION_PREPARED_APPEND_CONFLICT`；已封存恢复报告 `MANAGED_COMMAND_RECOVERY_FINISHED`。写入器拒绝通过 `HarnessError` 保留 `SESSION_DURABLE_LOG_*`、`SessionDurableLogError` 及原始原因。控制器失去所有者时报告 `TOOL_CONTEXT_UNAVAILABLE`，不发布通知。

## 迁移

1. 在明确的组合中启用此库前，将所有可能打开这些 Session 的读取器更新至包含托管事件定义的版本。参见[库的要求](../../../../packages/core/managed-command/README.zh.md)。
2. 为含托管记录的 Session 保留该读取器。不要删除记录、将其标记为可忽略，也不要用旧读取器重新打开同一数据来绕过拒绝。
3. 请求根日志前，先正常完成 Session 恢复。将未解决的恢复视为可检查但尚未完成的工作；不要发起替代效果或虚构完成 cut。
4. 确认更新后的读取器能够打开普通 Session 并识别托管 Session。有效的完成 cut 允许文档规定的下一条命令流程；未解决的历史仍必须拒绝创建新日志。

5. Bash、PowerShell 或后台终端发送使用的自定义任务注册表必须实现 `startAdmitted(spec, signal)`。基础提供者会拒绝不支持的准入，不会调用同步 `start`。进程创建、连接和终端输入必须保留在获准的 starter 内。仅在调用者仍有效，且 `JobError` 带有 `ordinaryNoEffect: true` 和 `JOB_LIMIT_REACHED` 或 `JOB_CONTROLLER_UNAVAILABLE` 时，前台 shell 调用才回退；未分类的拒绝和未知启动结果都不允许重发。
6. 服务附着 shell 调用的注册表必须支持 `trackCollection(id, exactAgent, toolCall)`。工具在移除前登记收集，不等待自身尚未产生的结果；注册表与准入持有者负责等待已提交结果及持久确认。保留已发布通知，不得把晋升时的部分输出算作收集。

受管理的目标要求可汇合的驱动器及确切归属的同步变更；延迟输入需要交付准入。普通目标保持不变。子代理生产者、控制器入口及已安装运行时资格验证仍是独立事项，也不保证约束后代进程。

可选子代理准入要求准确工具调用归属以及本地写入器、父代理返回的联合回执。实现者必须等待参与者钩子并保留不确定性；普通委派保持不变。参见[子代理所有者](../../../../packages/subagent/subagent/README.zh.md)。

显式直接子参与还需要 `managed-command/participant` version 1。写入前升级全部读取器；旧已知类型集合会拒绝它。恢复时提供准确且已正常恢复的子代理，并在绑定时取得管理器拥有的 `completionOf(binding)` promise。只有返回证明而无真实管理器完成结算仍是未解决。前台服务仍默认只对根记账；此库扩展不启用运行时配置。
