/** Browser-safe managed-command identities and control values. */
import type { Branded } from '@deepseek-ai/dsh-brand'
import type { MessageId } from '@deepseek-ai/dsh-llm/types'
import type { SessionId, SessionSeq } from '@deepseek-ai/dsh-session/types'


/** Identifies one managed command. */
export type ManagedCommandId = Branded<'CommandId'>
/** Existing managed-command identity export; identical to the unambiguous wire name. */
export type CommandId = ManagedCommandId
/** Idempotency identity of the prompt request that opened a command. */
export type CommandRequestId = Branded<'CommandRequestId'>
/** Identifies one external attempt to run a command. */
export type CommandAttemptId = Branded<'CommandAttemptId'>
/** Identifies one controller launch. */
export type CommandLaunchId = Branded<'CommandLaunchId'>
/** Identifies one admitted operation inside its command. */
export type OperationId = Branded<'OperationId'>
/** Unguessable identity of one single-use permit. */
export type PermitId = Branded<'PermitId'>
/** Idempotency identity of one stop request. */
export type StopId = Branded<'StopId'>

/** Closed version 1 command reference; every field takes part in equality. */
export interface CommandRef {
  readonly version: 1
  readonly commandId: ManagedCommandId
  readonly requestId: CommandRequestId
  readonly attemptId: CommandAttemptId
  readonly launchId: CommandLaunchId
}

/** First accepted reason for stopping a command. */
export type StopCause = 'user-cancel' | 'lease-lost' | 'deadline-exceeded' | 'needs-human'

/** Start of a turn attributed to an open operation. */
export interface TurnStart {
  readonly sessionId: SessionId
  readonly startSeq: SessionSeq
  readonly messageId: MessageId
  readonly operationId: OperationId
}

/** One ended, attributed turn. */
export interface CommandTurn extends TurnStart {
  readonly endSeq: SessionSeq
}

/**
 * Durable statement that every tracked operation ended and admission was closed.
 * It says nothing about detached processes, inner model calls of external
 * agents, or any other work that was never admitted.
 */
export interface CommandCut {
  readonly kind: 'quiescent' | 'stopped'
  readonly certifies: 'tracked-operations'
  /** Last root-session position before the cut record. */
  readonly throughSeq: SessionSeq
  /** Every attributed turn, in start order. */
  readonly turns: readonly CommandTurn[]
  readonly operations: number
}

/** Effect class authorized by one permit. */
export type PermitEffect = 'model' | 'tool' | 'job' | 'activation'

/** Complete identity a permit is bound to. */
export interface PermitIdentity {
  readonly ref: CommandRef
  readonly permitId: PermitId
  readonly operationId: OperationId
  readonly effect: PermitEffect
}

/** External authority's answer; it must repeat the complete permit identity. */
export interface PermitAnswer extends PermitIdentity {
  readonly allow: boolean
}

/** Request to stop one exact command. */
export interface StopCommandRequest {
  readonly ref: CommandRef
  readonly stopId: StopId
  readonly cause: StopCause
}

/** Lifecycle phase; `sealed` means a cut was selected and awaits durability. */
export type CommandPhase = 'open' | 'stopping' | 'sealed' | 'cut' | 'unresolved'

/** Command state after a stop request; `cut-sealed` means a cut was selected but may not be durable yet. */
export type StopState = 'wrong-command' | 'stopping' | 'cut-sealed' | 'cut' | 'unresolved'

/** Why a command can never be reported as completed. */
export type UnresolvedCode =
  | 'capacity-exceeded'
  | 'append-failed'
  | 'flush-failed'
  | 'operation-lost'
  | 'work-unsettled'
  | 'aborted-externally'

/** Terminal command result. A cut appears only after its own record was flushed. */
export type ManagedCommandResult =
  | { readonly state: 'cut'; readonly cut: CommandCut; readonly cutSeq: SessionSeq; readonly durable: true }
  | { readonly state: 'unresolved'; readonly code: UnresolvedCode }

/** Existing managed-command result export; identical to the unambiguous wire name. */
export type CommandResult = ManagedCommandResult

/** Prior state recovered from stored records; it retains only the last command's reference. */
export type PriorCommandState =
  | { readonly state: 'none' }
  | { readonly state: 'cut'; readonly ref: CommandRef; readonly cut: CommandCut }
  | { readonly state: 'unresolved'; readonly ref: CommandRef; readonly abandoned: boolean }

/** Why a root refused to open a command. */
export type OpenRefusal =
  | 'busy'
  | 'prior-unresolved'
  | 'duplicate-request'
  | 'request-conflict'
  | 'deadline-exceeded'
  | 'unresolved'
