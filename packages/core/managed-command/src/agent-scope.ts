/** Exact per-Agent producer state shared by one root command and its bound direct children. @module */
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { MessageId } from '@deepseek-ai/dsh-llm'
import type { SessionEvent, SessionSeq } from '@deepseek-ai/dsh-session'
import type { OperationId } from './types.ts'
/** Captured Session fact awaiting ordered command accounting. */
export type Fact =
  | { kind: 'start'; seq: SessionSeq; turn: number }
  | { kind: 'claim'; turn: number; messageId: MessageId }
  | { kind: 'tool-start'; seq: SessionSeq; turn: number; callId: string }
  | { kind: 'reserved'; turn: number; callId: string; callSeq: SessionSeq; messageId: MessageId }
  | { kind: 'tool-end'; turn: number; callId: string; messageId: MessageId; event: SessionEvent; failed: boolean }
  | { kind: 'end'; seq: SessionSeq; turn: number; outcome: 'done' | 'failed' | 'stopped' }

/** One admitted input and its observed durable delivery. */
export interface Input {
  operation: OperationId
  messageId: MessageId
  bytes?: string
  inserted?: SessionEvent
  observed?: boolean
  claimed?: number
  committed?: SessionEvent
  canceled?: SessionEvent
}
/** Current tool call and its exact committed return. */
export interface Call {
  seq: SessionSeq
  open: boolean
  reservedId?: MessageId
  messageId?: MessageId
  event?: SessionEvent
  failed?: boolean
}
/** Per-Agent turn anchored to its admitted input. */
export interface Turn {
  number: number
  seq: SessionSeq
  anchor?: Input
  ended: boolean
}
/** Live state, never a second ledger or independently budgeted command. */
export interface AgentScope {
  readonly agent: Agent
  started: boolean
  claimed: boolean
  ended: boolean
  turn?: Turn
  turns: Map<number, Turn>
  inputs: Map<MessageId, Input>
  calls: Map<string, Call>
  outcome: 'done' | 'failed' | 'stopped'
}

/**
 * Allocate state before releasing an exact child into its initial input.
 * @param agent - Exact registered Agent owning this scope.
 * @param input - Already admitted initial input.
 * @returns Producer state sharing the root command ledger.
 */
export function createAgentScope(agent: Agent, input: Input): AgentScope {
  return { agent, started: false, claimed: false, ended: false,
    turns: new Map(), inputs: new Map([[input.messageId, input]]), calls: new Map(), outcome: 'failed' }
}
