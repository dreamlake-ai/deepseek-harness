---
description: "记录持久化类型更改及其兼容性确认。"
kind: persistence-change
---

# 2026-12-24-managed-command-record

[English](2026-12-24-managed-command-record.md) | 中文

## 概述

将 managed-command/record 注册为必需的根 Session 账本事件，使用现有版本 1 闭合载荷。它记录命令身份、已接纳操作、归属轮次、停止证据及被跟踪操作切点，不增加模型可见的表面输入。

## 目录

- [声明](#declaration)
- [兼容性](#compatibility)
- [验证](#verification)
- [开发备注](#dev-note)

<a id="declaration"></a>
## 声明

```yaml persistence-change
schemaVersion: 1
id: 2026-12-24-managed-command-record
baseline: false
changes:
  - root: "event:managed-command/record"
    previous: null
    after: "183495cc835814c669870fbadfb241b75b12fac58c0426cb755a2ab4d77706ee"
    decision: same-version
```

<a id="compatibility"></a>
## 兼容性

保持物理 Session 格式 V4。已安装类型集合早于此判别标签的现有 V4 读取器会将其作为未知必需事件拒绝，不会跳过或重新解释账本。当前读取器先恢复普通 Session，再由有界所属日志适配器检查受管因果关系。此事件既不可忽略，也不是实验性插件记录。

<a id="verification"></a>
## 验证

所属源码测试通过持久化数据与 SessionStore 恢复、已准备的受管追加、确切 fsync 确认和重新恢复，对实际 none 与 zstd 文件进行往返验证。采用先前已知类型集合的已发布 V4 编解码器拒绝此事件，当前目录则接受。未解决历史、子参与、过期准备、取消及持久性失败仍被拒绝。这些测试不构成完整运行时或提供者执行的资格验证。

<a id="dev-note"></a>
## 开发备注

无。
