/**
 * Version 1 managed-command identities, ledger records, wire values, and injected ports.
 * @module
 */

import type { Branded } from '@deepseek-ai/dsh-brand'
import type { MessageId, ToolCallId } from '@deepseek-ai/dsh-llm'
import type { SessionId, SessionSeq } from '@deepseek-ai/dsh-session'

/** Identifies one managed command. */
export type CommandId = Branded<'CommandId'>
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
/** Exact job identity owned by the jobs registry. */
export type JobId = import('@deepseek-ai/dsh-jobs').JobId
/** The goal package's `GoalId` brand, restated because that package is a prospective consumer of this one. */
export type GoalId = Branded<'GoalId'>

/** Closed version 1 command reference; every field takes part in equality. */
export interface CommandRef {
  readonly version: 1
  readonly commandId: CommandId
  readonly requestId: CommandRequestId
  readonly attemptId: CommandAttemptId
  readonly launchId: CommandLaunchId
}

/** Exact work that made an operation necessary. */
export type OperationCause =
  | { readonly kind: 'prompt'; readonly requestId: CommandRequestId }
  | {
    readonly kind: 'tool'
    readonly sessionId: SessionId
    /** Disambiguates call ids, which can repeat across turns. */
    readonly turnStartSeq: SessionSeq
    readonly callId: ToolCallId
    readonly rootCallId: ToolCallId
  }
  | { readonly kind: 'operation'; readonly operationId: OperationId }

/** Work owned by one operation. */
export type OperationSubject =
  | { readonly kind: 'job'; readonly sessionId: SessionId; readonly jobId: JobId }
  /** One residency of a child session, not every later residency of that child. */
  | { readonly kind: 'activation'; readonly childId: SessionId }
  /** One armed period of a goal revision. */
  | { readonly kind: 'goal'; readonly goalId: GoalId; readonly revision: number }
  /** One input message; `round` is set only for a goal round. */
  | { readonly kind: 'delivery'; readonly sessionId: SessionId; readonly messageId: MessageId; readonly round?: number }

/** Reported end of an operation; `lost` makes the command permanently unresolved. */
export type OperationResult = 'done' | 'failed' | 'stopped' | 'not-started' | 'lost'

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

/** One ledger record; records are stored in the root session's log. */
export type ManagedCommandRecord = { readonly ref: CommandRef } & (
  | { readonly op: 'opened'; readonly deadlineAt: number; readonly messageId: MessageId }
  | { readonly op: 'admitted'; readonly operationId: OperationId; readonly cause: OperationCause; readonly subject: OperationSubject }
  | { readonly op: 'settled'; readonly operationId: OperationId; readonly result: OperationResult }
  | { readonly op: 'turn-started' } & TurnStart
  | { readonly op: 'turn-ended'; readonly sessionId: SessionId; readonly startSeq: SessionSeq; readonly endSeq: SessionSeq }
  | { readonly op: 'stopping'; readonly stopId: StopId; readonly cause: StopCause }
  | { readonly op: 'cut' } & CommandCut
  /** Diagnostic only: it neither resolves the command nor shows that its work ended. */
  | { readonly op: 'abandoned'; readonly byLaunchId: CommandLaunchId }
)

/** Exact direct-child residency reserved by the root before activation. */
export interface ChildParticipantIdentity {
  readonly runId: import('@deepseek-ai/dsh-subagent').SubagentRunId
  readonly rootSessionId: SessionId
  readonly parentSessionId: SessionId
  readonly childSessionId: SessionId
  readonly initialMessageId: MessageId
  readonly callId: ToolCallId
  readonly rootCallId: ToolCallId
}

/** Canonical final child row acknowledged by its retained owning writer. */
export interface ChildParticipantEnd {
  readonly startSeq: SessionSeq
  readonly liveFromSeq: SessionSeq
  readonly throughSeq: SessionSeq
  readonly entrySha256: string
}

/** Required direct-child accounting; every phase repeats the exact reservation. */
export type ManagedCommandParticipant = ChildParticipantIdentity & {
  readonly version: 1
  readonly ref: CommandRef
  readonly operationId: OperationId
} & (
  | { readonly phase: 'reserved' }
  | { readonly phase: 'bound'; readonly startSeq: SessionSeq }
  | { readonly phase: 'child-ended' } & ChildParticipantEnd
  | { readonly phase: 'returned'; readonly messageId: MessageId; readonly parentEventSeq: SessionSeq; readonly parentEntrySha256: string } & ChildParticipantEnd
)

/** Explicit normally restored child lookup; resolving an ID never grants live adoption. */
export interface ChildParticipantResolver {
  /**
   * Supply the exact already restored and announced child, without starting an Agent.
   * @param participant - immutable completed reservation and acknowledged final row.
   * @returns the exact child and its owning persistence service; absence refuses recovery.
   */
  resolve(participant: Extract<ManagedCommandParticipant, { phase: 'returned' }>): Promise<{
    readonly session: import('@deepseek-ai/dsh-session').Session
    readonly persistence: import('@deepseek-ai/dsh-session-persistence').SessionPersistence
  } | undefined>
}

/** Live H1 adapter owned by an explicitly participant-enabled root journal. */
export type ChildAdmissionFactory = (
  command: import('./index.ts').ManagedCommand,
  root: import('@deepseek-ai/dsh-agent').Agent,
  subagents: import('@deepseek-ai/dsh-subagent').SubagentRuntime,
  authorize: (request: import('@deepseek-ai/dsh-subagent').SubagentAdmissionRequest) => Extract<OperationCause, { kind: 'tool' }>,
  hooks?: ChildProducerHooks,
) => import('@deepseek-ai/dsh-subagent').SubagentAdmission

/** Foreground producer registration owned by the exact participant lifecycle. */
export interface ChildProducerHooks {
  /** Install guards after bound ACK, before initial input; failure refuses that input. */
  bound(binding: import('@deepseek-ai/dsh-subagent').SubagentChildBinding, operationId: OperationId): void | Promise<void>
  /** Join producer guards and reserve parent delivery before the final child ACK/publication. */
  beforeReturn(binding: import('@deepseek-ai/dsh-subagent').SubagentChildBinding, operationId: OperationId,
    message: import('@deepseek-ai/dsh-session').UserMessage): Promise<void>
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

/** Why an effect was not authorized or not run. */
export type PermitRefusal =
  | 'refused'
  | 'timed-out'
  | 'authority-unreachable'
  | 'sealed'
  | 'deadline-exceeded'
  | 'unresolved'
  | 'operation-closed'
  | 'effect-mismatch'
  | 'not-granted'

/** Outcome of asking for one permit. */
export type PermitDecision =
  | { readonly granted: true; readonly permit: PermitIdentity }
  | { readonly granted: false; readonly code: PermitRefusal }

/** Outcome of presenting one permit; `value` is the effect's own return value, possibly a promise. */
export type DispatchOutcome<T> =
  | { readonly dispatched: true; readonly value: T }
  | { readonly dispatched: false; readonly code: PermitRefusal }

/** Request to open a command on a root session. `deadlineAt` is exact epoch milliseconds. */
export interface OpenCommandRequest {
  readonly ref: CommandRef
  readonly deadlineAt: number
  readonly messageId: MessageId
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
export type CommandResult =
  | { readonly state: 'cut'; readonly cut: CommandCut; readonly cutSeq: SessionSeq; readonly durable: true }
  | { readonly state: 'unresolved'; readonly code: UnresolvedCode }

/** Why an operation, turn, or hold was not admitted. */
export type AdmissionRefusal = 'sealed' | 'deadline-exceeded' | 'unresolved' | 'unattributed' | 'duplicate'

/** Outcome of admitting one operation. */
export type OperationAdmission =
  | { readonly admitted: true; readonly operationId: OperationId }
  | { readonly admitted: false; readonly code: AdmissionRefusal }

/** Outcome of recording a turn start. */
export type TurnAdmission =
  | { readonly admitted: true }
  | { readonly admitted: false; readonly code: AdmissionRefusal }

/** Outcome of taking a hold. `release` acts once. */
export type HoldAdmission =
  | { readonly admitted: true; readonly release: () => void }
  | { readonly admitted: false; readonly code: AdmissionRefusal }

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

/** Wall clock, monotonic clock, and one-shot timer. */
export interface CommandClock {
  /** @returns current epoch milliseconds; it may move backwards. */
  wallNow(): number
  /** @returns milliseconds from a fixed origin; it never decreases. */
  monotonicNow(): number
  /**
   * Run a callback once.
   * @param delayMs - non-negative delay, at most 2147483647.
   * @param callback - invoked asynchronously, never from inside `schedule`.
   * @returns an idempotent canceller.
   */
  schedule(delayMs: number, callback: () => void): () => void
}

/** Root-session log operations. */
export interface CommandJournal {
  /** Absent keeps root-only behavior; present records explicitly owned direct-child phases. */
  readonly participants?: {
    /** Measure the exact next immutable participant candidate, including LF. */
    encodedBytes(record: ManagedCommandParticipant): number
    /** Commit that same one-shot candidate and return its root position. */
    append(record: ManagedCommandParticipant): SessionSeq
  }

  /**
   * Measure the next append.
   * @param record - record about to be appended.
   * @returns exact UTF-8 bytes of the complete stored entry, including event envelope, metadata, and separator.
   */
  encodedBytes(record: ManagedCommandRecord): number
  /**
   * Append synchronously; it must not re-enter the command.
   * @param record - record to append.
   * @returns the position assigned to the record.
   */
  append(record: ManagedCommandRecord): SessionSeq
  /** @returns the root log's last position. */
  position(): SessionSeq
  /**
   * Store everything appended so far in the root and all participating child sessions.
   * @returns true only after every one of those logs is durable.
   */
  flush(): Promise<boolean>
}

/** Delivery of permit requests to the external authority. */
export interface PermitAuthority {
  /**
   * Publish one request. The answer arrives through `answerPermit`, possibly before this method returns.
   * @param request - exact identity to answer.
   */
  publish(request: PermitIdentity): void
}

/** Capabilities injected into every command opened by one root. */
export interface CommandPorts {
  readonly clock: CommandClock
  readonly journal: CommandJournal
  readonly authority: PermitAuthority
}

/** Incremental use of the same causal reducer as batch recovery. */
export interface PriorCommandRecovery {
  /**
   * Accept one validated record without declaring end of input.
   * @param record - trusted immutable decoded record in root log order.
   * @returns `done` when unresolved evidence forbids pulling more input.
   */
  accept(record: ManagedCommandRecord | ManagedCommandParticipant): { readonly done: boolean }
  /**
   * Seal input; an open command stays unresolved.
   * @returns the retained causal state.
   */
  finish(): PriorCommandState
}

/** Incremental recovery from exact bounded UTF-8 required-entry bytes. */
export interface EncodedPriorCommandRecovery {
  /**
   * Account and validate one complete LF-terminated entry before reducing it.
   * @param entry - exact independently owned raw entry bytes.
   * @returns `done` when unresolved evidence forbids pulling more input.
   */
  acceptEntry(entry: Uint8Array): { readonly done: boolean }
  /**
   * Seal input, preserving unresolved active work.
   * @returns the retained causal state.
   */
  finish(): PriorCommandState
}

/** Required root-log record; older builds refuse this discriminator. */
declare module '@deepseek-ai/dsh-session/types' {
  interface SessionEventMap {
    /**
     * Durable managed-command ledger, never a model-visible surface event.
     * @param data - Exact version 1 command identity and ledger operation.
     */
    'managed-command/record': ManagedCommandRecord
    /** Required direct-child accounting, never a model-visible surface event. */
    'managed-command/participant': ManagedCommandParticipant
  }
}

/** Stable recovery exposes no append port for unresolved history. */
export type SessionCommandJournalRecovery =
  | { readonly status: 'ready'; readonly prior: Exclude<PriorCommandState, { state: 'unresolved' }>; readonly journal: CommandJournal; readonly acknowledgePrefix: () => Promise<void>; readonly createChildAdmission?: ChildAdmissionFactory }
  | { readonly status: 'unresolved'; readonly prior: Extract<PriorCommandState, { state: 'unresolved' }> }

/** Trusted in-process authority for one root Agent, admitted jobs, goals and exact completion inputs. */
export interface ManagedAgentOptions {
  /** Explicit direct-child runtime and already-restored participant lookup; no live adoption. */
  readonly children?: {
    readonly runtime: import('@deepseek-ai/dsh-subagent').SubagentRuntime
    readonly participants: ChildParticipantResolver
  }
  readonly clock: CommandClock
  readonly authority: PermitAuthority
  /** Synchronous current host/owner fence, repeated after awaits and before dispatch. */
  readonly assertCurrent: () => void
  /** Attachment cancellation; accounting retains its separate lifecycle signal until joined disposal. */
  readonly signal?: AbortSignal
}

/** Root command handle; it cannot admit or settle raw ledger operations. */
export interface ManagedAgentHandle {
  /** Capture and deliver exactly one immutable opening message from true idle. */
  open(request: OpenCommandRequest, message: import('@deepseek-ai/dsh-session').UserMessage): Promise<
    | { readonly opened: true; readonly command: { readonly ref: CommandRef; readonly result: Promise<CommandResult> } }
    | { readonly opened: false; readonly code: OpenRefusal }>
  /** Supply one exact external permit decision; never creates or renews a permit. */
  answerPermit(answer: PermitAnswer): boolean
  /** Stop one exact command and join Agent/goal drivers, admitted jobs, exact inputs and accounting. */
  stop(request: StopCommandRequest): Promise<{ readonly state: StopState; readonly result?: CommandResult }>
  /** Read current in-process state under the host authority fence. */
  observe(): { readonly poisoned: boolean; readonly disposed: boolean; readonly phase?: CommandPhase; readonly ref?: CommandRef }
  /** Close admission and join owned work before removing listeners/attachment. */
  dispose(): Promise<void>
}
