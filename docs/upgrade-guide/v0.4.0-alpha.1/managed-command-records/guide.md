---
kind: upgrade-guide
description: Sessions written by the opt-in managed-command library require a reader that recognizes its required records.
---

# Reading managed-command Sessions

English | [中文](guide.zh.md)

## Change

The optional `@deepseek-ai/dsh-managed-command` library writes required `managed-command/record` events. Older readers reject Sessions containing these events instead of ignoring their effect-accounting state. Ordinary Sessions without managed records remain readable. No shipped runtime profile enables this library automatically.

Recovery requires normal Session restoration and the owning writer. A recovered prefix never authorizes replay; process exit or owner disconnection cannot complete unresolved work.

Use `SessionStore.prepareAppend(session, type, data)` and `LlmRuntime.createDispatchAdmission(signal)` on their owning classes. Consumed or stale events report `SESSION_PREPARED_APPEND_CONFLICT`; sealed recovery reports `MANAGED_COMMAND_RECOVERY_FINISHED`. Writer refusals retain `SESSION_DURABLE_LOG_*`, `SessionDurableLogError` and their cause through `HarnessError`. A controller without its owner reports `TOOL_CONTEXT_UNAVAILABLE` without publishing.

## Migration

1. Before enabling the library explicitly, update every Session reader to support managed records and participant versions 1 and 2. See the [library requirements](../../../../packages/core/managed-command/README.md).
2. Keep that reader available for Sessions containing managed records. Do not remove records, mark them ignorable, or reopen the same data with an older reader to bypass a refusal.
3. Complete normal Session restoration before requesting the root journal. Treat unresolved recovery as inspectable incomplete work; do not issue a replacement effect or invent a completion cut.
4. Verify ordinary Sessions, version 1 children and a version 2 follow-up restore with the updated reader. Older readers must refuse version 2. Completed cuts permit the next-command flow; unresolved history must still refuse a new journal.

5. Custom job registries used by Bash, PowerShell or background terminal sends must implement `startAdmitted(spec, signal)`. The base provider refuses unsupported admission instead of calling synchronous `start`. Keep process creation, connection and terminal input inside the admitted starter. A foreground shell call falls back only for a live caller and `JobError` carrying `ordinaryNoEffect: true` with `JOB_LIMIT_REACHED` or `JOB_CONTROLLER_UNAVAILABLE`; unclassified refusal and unknown startup never permit a resend.
6. Registries serving attached shell calls must support `trackCollection(id, exactAgent, toolCall)`. The tool registers collection before removal without awaiting its own future result; the registry and admission owner join the committed result and durable acknowledgement. Preserve an already-published notice and never count promoted partial output as collection.

Managed goals require joined drivers, attributed mutations and admitted deferred inputs. Ordinary goals are unchanged. Child participation does not guarantee descendant containment.

Child admission requires exact tool attribution, joined writer/return receipts and uncertainty retention. Ordinary delegation is unchanged; see the [subagent owner](../../../../packages/subagent/subagent/README.md).

First residencies retain required `managed-command/participant` version 1. One same-command follow-up writes required version 2, bound to the settled predecessor, both return acknowledgements and prior child-prefix digest; see the [compatibility record](../../../persistence-changes/2026-12-25-managed-child-followup.md). Bind normally restored children with manager-owned `completionOf(binding)`. Return without completion remains unresolved. Foreground accounting defaults to root-only.

Attach `children: { runtime, participants }` using the current service and restored writers, never IDs alone. Child model/tools share the root command; child jobs/goals refuse. Runtime context needs final exact-message admission, not `source.kind` authorization. [Direct child attachment](../../../../packages/core/managed-command/README.md#direct-child-agents) specifies acknowledgements, joins and stop behavior. Installed qualification remains separate.
