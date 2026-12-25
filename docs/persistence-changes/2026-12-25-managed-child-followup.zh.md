---
description: "记录持久化类型更改及其兼容性确认。"
kind: persistence-change
---

# 2026-12-25-managed-child-followup

[English](2026-12-25-managed-child-followup.md) | 中文

## 概述

为开放根命令中已返回的同一直接子代理增加一次驻留，引入必需的 version 2 受管子参与者行。

## 目录

- [声明](#declaration)
- [兼容性](#compatibility)
- [验证](#verification)
- [开发备注](#dev-note)

<a id="declaration"></a>
## 声明

```yaml persistence-change
schemaVersion: 1
id: 2026-12-25-managed-child-followup
baseline: false
changes:
  - root: "event:managed-command/participant"
    previous: "2026-12-24-managed-command-participant"
    after: "5fbe60db1227b96e599bf8e67d0022c66f135e491beaf304fb7bfaae698c9512"
    decision: same-version
```

<a id="compatibility"></a>
## 兼容性

Session 物理格式保持不变。Version 1 参与者行保留原有语义。Version 2 要求准确的已结算 version 1 前驱、两次返回确认及先前子前缀摘要。实际前代 version 1 解析器及编码恢复读取器会拒绝必需的 version 2 行，不能忽略新增驻留后确认其工作。当前读取器接受已有 version 1 行，拒绝缺失、乱序或不一致的继续驻留证据。恢复通过最新正常恢复的子代理验证两次驻留，不追加或修复存储。

<a id="verification"></a>
## 验证

执行实际前代及当前解析器与归约器：四项兼容性控制通过。实际 send_message 工具创建同一子代理的两次驻留；none 与 zstd 持久化通过重复冷恢复周期。受管账本、子代理及真实工具的聚焦套件通过 156 项，包含前驱延迟结算 RED 后 GREEN、预留确认丢失、权限变更及实体化前停止。基线与候选模式比较仍单独进行。

<a id="dev-note"></a>
## 开发备注

无。
