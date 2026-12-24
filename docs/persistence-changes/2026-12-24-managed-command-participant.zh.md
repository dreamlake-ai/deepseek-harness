---
description: "记录持久化类型更改及其兼容性确认。"
kind: persistence-change
---

# 2026-12-24-managed-command-participant

[English](2026-12-24-managed-command-participant.md) | 中文

## 概述

向可选托管根日志增加必需的第一版直接子参与记录，包含 reserved、bound、child-ended 与 returned 阶段。

## 目录

- [声明](#declaration)
- [兼容性](#compatibility)
- [验证](#verification)
- [开发备注](#dev-note)

<a id="declaration"></a>
## 声明

```yaml persistence-change
schemaVersion: 1
id: 2026-12-24-managed-command-participant
baseline: false
changes:
  - root: "event:managed-command/participant"
    previous: null
    after: "c73db8f60637a9d482240687241543017fea32ebe7216cec66ff6ae3024fd21d"
    decision: same-version
```

<a id="compatibility"></a>
## 兼容性

既有 managed-command/record 字节保持不变。当前 V4 读取器识别新增必需判别标签 managed-command/participant；旧已知类型集合会拒绝它，而非忽略子记账。不改变物理编解码器或历史格式。默认仍只处理根。恢复要求正常恢复的准确子写入器、已验证返回证据及实际激活结算；不完整参与者不会授予新命令。

<a id="verification"></a>
## 验证

合格 Node 下的 账本与日志用例包含专门的旧已知类型拒绝测试；另外验证实际 none/zstd Agent 与子代理恢复、等待及失败确认、最终管理器完成、准确恢复标记、尾部变化及共享解码前限制。不声称运行时或提供者已通过验证。

<a id="dev-note"></a>
## 开发备注

无。
