---
kind: upgrade-guide
description: Sessions written by the opt-in managed-command library require a reader that recognizes its required records.
---

# Reading managed-command Sessions

English | [中文](guide.zh.md)

## Change

The optional `@deepseek-ai/dsh-managed-command` library writes required `managed-command/record` events. Older readers reject Sessions containing these events instead of ignoring their effect-accounting state. Ordinary Sessions without managed records remain readable. No shipped runtime profile enables this library automatically.

Managed journal recovery also requires normal Session restoration and the exact owning persistence writer. A stable recovered prefix is not permission to repeat an earlier command. An unresolved or abandoned command does not become complete when its process exits or its owner disconnects.

The prepared event and final dispatch helpers are exposed by the owning classes: `SessionStore.prepareAppend(session, type, data)` and `LlmRuntime.createDispatchAdmission(signal)`. They are not additional plugin-root constructor or function exports. A consumed or stale prepared event now reports `SESSION_PREPARED_APPEND_CONFLICT`; input to an already sealed recovery reports `MANAGED_COMMAND_RECOVERY_FINISHED`. Durable writer refusals retain their existing `SESSION_DURABLE_LOG_*` codes and `SessionDurableLogError` name through `HarnessError`, including an optional original cause. A completion controller that has lost its owner reports `TOOL_CONTEXT_UNAVAILABLE`; it does not publish the notice.

## Migration

1. Before enabling the library in an explicit composition, update every reader that may open those Sessions to a release containing the managed event definition. See the [library requirements](../../../../packages/core/managed-command/README.md).
2. Keep that reader available for Sessions containing managed records. Do not remove records, mark them ignorable, or reopen the same data with an older reader to bypass a refusal.
3. Complete normal Session restoration before requesting the root journal. Treat unresolved recovery as inspectable incomplete work; do not issue a replacement effect or invent a completion cut.
4. Verify that the updated reader opens an ordinary Session and recognizes a managed Session. A valid completed cut permits the documented next-command flow; unresolved history must still refuse a new journal.

This library checkpoint does not enable shell/terminal producer integration, goals, children, a public controller or a qualified installed runtime. It makes no descendant-containment guarantee.
