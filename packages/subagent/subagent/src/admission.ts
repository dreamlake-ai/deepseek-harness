/** Opt-in host admission and retained local child completion evidence.
 * @module @deepseek-ai/dsh-subagent/admission
 */
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { ToolCallId } from '@deepseek-ai/dsh-llm'
import type { Session, SessionId, UserMessage } from '@deepseek-ai/dsh-session'
import type { SessionDurableAck, SessionDurableLog } from '@deepseek-ai/dsh-session-persistence'
import type { SubagentProvider, SubagentResult, SubagentRunId } from './types.ts'

/** Exact tool execution responsible for a managed local activation. */
export interface SubagentToolCall {
  readonly callId: ToolCallId
  readonly rootCallId: ToolCallId
}

/** Captured before local creation; object identity is retained through completion. */
export interface SubagentAdmissionRequest {
  readonly root: Agent
  readonly parent: Agent
  readonly session: Session
  readonly provider: SubagentProvider
  readonly runId: SubagentRunId
  readonly childId: SessionId
  readonly initialMessage: UserMessage
  readonly delivery: 'parent'
  readonly toolCall: SubagentToolCall
  readonly signal: AbortSignal
  /** Exact manager-completed first residency; absent for fresh creation. */
  readonly continuation?: { readonly binding: SubagentChildBinding; readonly receipt: SubagentCompletionReceipt }
}

/** Exact local objects established by normal Agent creation and persistence. */
export interface SubagentChildBinding {
  readonly request: SubagentAdmissionRequest
  readonly child: Agent
  readonly session: Session
  readonly writer: SessionDurableLog
}

/** Immutable parent message reserved before child disposal; never regenerated on uncertainty. */
export interface SubagentReturnTicket {
  readonly request: SubagentAdmissionRequest
  readonly message: UserMessage
}

/** Local evidence; no root command cut or descendant-completion assertion. */
export interface SubagentCompletionReceipt {
  readonly request: SubagentAdmissionRequest
  readonly state: 'not-started' | 'joined' | 'unresolved'
  readonly childAck?: SessionDurableAck
  readonly returnTicket?: SubagentReturnTicket
  readonly parentAck?: SessionDurableAck
}

/** Joined owner hooks; rejection is retained as unresolved and never retried. */
export interface SubagentActivationParticipant {
  /** Validate the exact restored prefix before Agent initialization may release queued work; required for continuation. */
  restored?(binding: SubagentChildBinding): Promise<void>
  /** Install child admission before any initial input; reject unsupported composition. */
  bind(binding: SubagentChildBinding): Promise<void>
  /** Reserve the exact immutable return message before releasing child residency. */
  prepareReturn(request: SubagentAdmissionRequest, result: SubagentResult, message: UserMessage): Promise<SubagentReturnTicket>
  /** Invoke publish once, synchronously inside an authorized scope, and join its actual parent commit and owning ACK. */
  publishReturn(ticket: SubagentReturnTicket, publish: () => void): Promise<void>
  /** Join owner completion accounting; called only after child disposal and parent publication join. */
  complete(receipt: SubagentCompletionReceipt): Promise<void>
  /** Join failed admission or completion accounting without new effects or replacement publication. */
  fail(receipt: SubagentCompletionReceipt, error: unknown): Promise<void>
}

/** One synchronous, single-use start scope, granted after the owner's durable admission. */
export interface SubagentActivationPermit {
  readonly participant: SubagentActivationParticipant
  /** Preserve the starter's exact return value; deferred or repeated invocation refuses. */
  start<T>(starter: () => T): T
}

/** Owner of durable authorization and child effect guards; absent means ordinary behavior. */
export interface SubagentAdmission {
  /** Exact first residency retained by the current command, or undefined; never activates a child. */
  continuation?(childId: SessionId): SubagentAdmissionRequest['continuation']
  /** Revalidate the exact retained request synchronously before and after awaited work. */
  assertCurrent(request: SubagentAdmissionRequest): void
  /** Grant one start or reject before creation; no unguarded fallback. */
  prepare(request: SubagentAdmissionRequest): Promise<SubagentActivationPermit>
}

/** Registration owns pending materializations, children and selected return paths. */
export interface SubagentAdmissionRegistration {
  /** Close admission synchronously and signal owned pending/active work. */
  close(): void
  /** Join owned work and return retained receipts; does not itself close admission. */
  join(): Promise<readonly SubagentCompletionReceipt[]>
  /** Close and join; retire only fully resolved entries, retaining unknown ownership. */
  dispose(): Promise<readonly SubagentCompletionReceipt[]>
}

/** Freeze a newly owned message tree without changing its identity or content.
 * @param value - an owned JSON-like message or result, never an Agent or Session.
 * @returns the same recursively frozen value.
 */
export function freezeOwned<T>(value: T): T {
  if (value !== null && typeof value === 'object') {
    for (const item of Object.values(value)) freezeOwned(item)
    Object.freeze(value)
  }
  return value
}
