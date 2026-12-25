/**
 * Managed-command ledger: causal operations and turns, single-use effect
 * permits, stop, and durable completion cuts for one command per root session.
 *
 * The required event and root owning journal are registered; no producer,
 * command endpoint or bundle row uses this package. Its completion statement
 * covers only operations that a caller admitted; it cannot show that detached processes or other descendants ended.
 * @module @deepseek-ai/dsh-managed-command
 */

import { randomUUID } from 'node:crypto'
import { TextDecoder } from 'node:util'
import { brandNumber, brandString } from '@deepseek-ai/dsh-brand'
import { HarnessError } from '@deepseek-ai/dsh-error'
import type { MessageId, ToolCallId } from '@deepseek-ai/dsh-llm'
import type { SessionId, SessionSeq } from '@deepseek-ai/dsh-session'
import { assertNever } from '@deepseek-ai/dsh-util-values'
import { z } from 'zod'
import type {
  AdmissionRefusal,
  PriorCommandRecovery,
  EncodedPriorCommandRecovery,
  CommandAttemptId,
  CommandCut,
  CommandId,
  CommandLaunchId,
  CommandPhase,
  CommandPorts,
  CommandRef,
  CommandRequestId,
  CommandResult,
  DispatchOutcome,
  GoalId,
  HoldAdmission,
  JobId,
  ManagedCommandRecord,
  ManagedCommandParticipant,
  CommandJournal,
  OpenCommandRequest,
  OpenRefusal,
  OperationAdmission,
  OperationCause,
  OperationId,
  OperationResult,
  OperationSubject,
  PermitAnswer,
  PermitDecision,
  PermitEffect,
  PermitId,
  PermitIdentity,
  PermitRefusal,
  PriorCommandState,
  StopCause,
  StopCommandRequest,
  StopId,
  StopState,
  TurnAdmission,
  TurnStart,
  UnresolvedCode,
} from './types.ts'

export type * from './types.ts'
export { attachManagedAgentRoot, ManagedAgentError } from './service.ts'
export { createSessionCommandJournal, ManagedCommandJournalError } from './journal.ts'

/** Fixed version 1 safety ceilings for one command; exceeding one makes the command unresolved. */
export const MANAGED_COMMAND_LIMITS = Object.freeze({
  operations: 2048,
  turns: 256,
  outstandingPermits: 64,
  records: 8192,
  encodedBytes: 4 * 1024 * 1024,
  permitWaitMs: 5000,
})

/** Largest delay Node timers accept without firing immediately. */
const MAX_TIMER_MS = 2_147_483_647

/** A wire or stored value is not a valid version 1 managed-command value. */
export class ManagedCommandFormatError extends HarnessError {
  constructor(subject: string, error: z.ZodError) {
    super(`Invalid managed-command ${subject}: ${z.prettifyError(error)}`, 'MANAGED_COMMAND_FORMAT', { cause: error })
  }
}

const idText = z.string().min(1).max(256)
const count = z.int().nonnegative()
const seq = count.transform(value => brandNumber<SessionSeq>(value))
const sessionId = idText.transform(value => brandString<SessionId>(value))
const messageId = idText.transform(value => brandString<MessageId>(value))
const callId = idText.transform(value => brandString<ToolCallId>(value))
const requestId = idText.transform(value => brandString<CommandRequestId>(value))
const launchId = idText.transform(value => brandString<CommandLaunchId>(value))
const operationId = idText.transform(value => brandString<OperationId>(value))
const permitId = idText.transform(value => brandString<PermitId>(value))
const stopId = idText.transform(value => brandString<StopId>(value))
const stopCause = z.enum(['user-cancel', 'lease-lost', 'deadline-exceeded', 'needs-human'])

const refSchema = z.strictObject({
  version: z.literal(1),
  commandId: idText.transform(value => brandString<CommandId>(value)),
  requestId,
  attemptId: idText.transform(value => brandString<CommandAttemptId>(value)),
  launchId,
})

const causeSchema = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('prompt'), requestId }),
  z.strictObject({ kind: z.literal('tool'), sessionId, turnStartSeq: seq, callId, rootCallId: callId }),
  z.strictObject({ kind: z.literal('operation'), operationId }),
])

const subjectSchema = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('job'), sessionId, jobId: idText.transform(value => brandString<JobId>(value)) }),
  z.strictObject({ kind: z.literal('activation'), childId: sessionId }),
  z.strictObject({ kind: z.literal('goal'), goalId: idText.transform(value => brandString<GoalId>(value)), revision: count }),
  z.strictObject({ kind: z.literal('delivery'), sessionId, messageId, round: count.exactOptional() }),
])

const turnStartFields = { sessionId, startSeq: seq, messageId, operationId }

const recordSchema = z.discriminatedUnion('op', [
  z.strictObject({ ref: refSchema, op: z.literal('opened'), deadlineAt: count, messageId }),
  z.strictObject({ ref: refSchema, op: z.literal('admitted'), operationId, cause: causeSchema, subject: subjectSchema }),
  z.strictObject({
    ref: refSchema, op: z.literal('settled'), operationId,
    result: z.enum(['done', 'failed', 'stopped', 'not-started', 'lost']),
  }),
  z.strictObject({ ref: refSchema, op: z.literal('turn-started'), ...turnStartFields }),
  z.strictObject({ ref: refSchema, op: z.literal('turn-ended'), sessionId, startSeq: seq, endSeq: seq }),
  z.strictObject({ ref: refSchema, op: z.literal('stopping'), stopId, cause: stopCause }),
  z.strictObject({
    ref: refSchema, op: z.literal('cut'),
    kind: z.enum(['quiescent', 'stopped']),
    certifies: z.literal('tracked-operations'),
    throughSeq: seq,
    turns: z.array(z.strictObject({ ...turnStartFields, endSeq: seq })).max(MANAGED_COMMAND_LIMITS.turns),
    operations: count.max(MANAGED_COMMAND_LIMITS.operations),
  }),
  z.strictObject({ ref: refSchema, op: z.literal('abandoned'), byLaunchId: launchId }),
])

const participantFields = {
  ref: refSchema, operationId,
  runId: idText.transform(value => brandString<import('@deepseek-ai/dsh-subagent').SubagentRunId>(value)),
  rootSessionId: sessionId, parentSessionId: sessionId, childSessionId: sessionId,
  initialMessageId: messageId, callId, rootCallId: callId,
}
const endFields = { startSeq: seq, liveFromSeq: seq, throughSeq: seq, entrySha256: z.string().regex(/^[a-f0-9]{64}$/) }
const hash = z.string().regex(/^[a-f0-9]{64}$/)
const previousParticipant = z.strictObject({ ...endFields, operationId, runId: participantFields.runId,
  initialMessageId: messageId, messageId, parentEventSeq: seq, parentEntrySha256: hash, prefixSha256: hash })
function participantPhases<T extends z.ZodRawShape>(versionFields: T) {
  const fields = { ...participantFields, ...versionFields }
  return z.discriminatedUnion('phase', [
    z.strictObject({ ...fields, phase: z.literal('reserved') }),
    z.strictObject({ ...fields, phase: z.literal('bound'), startSeq: seq }),
    z.strictObject({ ...fields, phase: z.literal('child-ended'), ...endFields }),
    z.strictObject({ ...fields, phase: z.literal('returned'), ...endFields, messageId, parentEventSeq: seq, parentEntrySha256: hash }),
  ])
}
const participantSchema = z.union([
  participantPhases({ version: z.literal(1) }),
  participantPhases({ version: z.literal(2), previous: previousParticipant }),
])

const openSchema = z.strictObject({ ref: refSchema, deadlineAt: count, messageId })
const stopSchema = z.strictObject({ ref: refSchema, stopId, cause: stopCause })
const answerSchema = z.strictObject({
  ref: refSchema, permitId, operationId,
  effect: z.enum(['model', 'tool', 'job', 'activation']),
  allow: z.boolean(),
})

/** Parse with a closed schema and convert the failure to this package's coded error. */
function parse<T>(schema: z.ZodType<T>, subject: string, value: unknown): T {
  const parsed = schema.safeParse(value)
  if (!parsed.success) throw new ManagedCommandFormatError(subject, parsed.error)
  return parsed.data
}

/**
 * Parse one wire open request; unknown fields and versions are rejected.
 * @param value - decoded wire value.
 * @returns the typed request.
 * @throws ManagedCommandFormatError when the value does not match.
 */
export function parseOpenCommandRequest(value: unknown): OpenCommandRequest {
  return parse(openSchema, 'open request', value)
}

/**
 * Parse one wire stop request; unknown fields and versions are rejected.
 * @param value - decoded wire value.
 * @returns the typed request.
 * @throws ManagedCommandFormatError when the value does not match.
 */
export function parseStopCommandRequest(value: unknown): StopCommandRequest {
  return parse(stopSchema, 'stop request', value)
}

/**
 * Parse one wire permit answer; unknown fields and versions are rejected.
 * @param value - decoded wire value.
 * @returns the typed answer.
 * @throws ManagedCommandFormatError when the value does not match.
 */
export function parsePermitAnswer(value: unknown): PermitAnswer {
  return parse(answerSchema, 'permit answer', value)
}

/**
 * Parse one stored ledger record; unknown fields, operations, and versions are rejected.
 * @param value - decoded record payload, without its session-event envelope.
 * @returns the typed record.
 * @throws ManagedCommandFormatError when the value does not match.
 */
export function parseManagedCommandRecord(value: unknown): ManagedCommandRecord {
  return parse(recordSchema, 'record', value)
}

/**
 * Parse a required closed direct-child phase.
 * @param value - decoded participant payload.
 * @returns exact fresh v1 or linked follow-up v2 data; unknown fields and versions refuse.
 */
export function parseManagedCommandParticipant(value: unknown): ManagedCommandParticipant {
  return parse(participantSchema, 'participant', value)
}

/** Apply the same participant transitions to live accounting and recovered records. */
function advanceParticipant(
  states: Map<OperationId, ManagedCommandParticipant>, record: ManagedCommandParticipant,
  subject: OperationSubject | undefined, cause: OperationCause | undefined, outstanding: ReadonlyMap<OperationId, OperationSubject>,
): boolean {
  const old = states.get(record.operationId)
  if (subject?.kind !== 'activation' || subject.childId !== record.childSessionId
    || record.parentSessionId !== record.rootSessionId || record.childSessionId === record.rootSessionId) return false
  if (record.phase === 'reserved') {
    if (cause?.kind !== 'tool' || cause.sessionId !== record.rootSessionId
      || cause.callId !== record.callId || cause.rootCallId !== record.rootCallId) return false
    if (old !== undefined || [...states.values()]
      .some(row => row.runId === record.runId || row.initialMessageId === record.initialMessageId)) return false
    const prior = [...states.values()].filter(row => row.childSessionId === record.childSessionId)
    if (record.version === 1) { if (prior.length !== 0) return false }
    else {
      const previous = prior[0]
      if (prior.length !== 1 || previous?.version !== 1 || previous.phase !== 'returned' || outstanding.has(previous.operationId)
        || !sameRef(previous.ref, record.ref) || previous.operationId !== record.previous.operationId
        || previous.runId !== record.previous.runId || previous.initialMessageId !== record.previous.initialMessageId
        || previous.messageId !== record.previous.messageId || previous.parentEventSeq !== record.previous.parentEventSeq
        || previous.parentEntrySha256 !== record.previous.parentEntrySha256 || previous.startSeq !== record.previous.startSeq
        || previous.liveFromSeq !== record.previous.liveFromSeq || previous.throughSeq !== record.previous.throughSeq
        || previous.entrySha256 !== record.previous.entrySha256) return false
    }
  } else {
    if (old === undefined || !sameRef(old.ref, record.ref) || old.version !== record.version
      || old.runId !== record.runId || old.rootSessionId !== record.rootSessionId
      || old.parentSessionId !== record.parentSessionId || old.childSessionId !== record.childSessionId
      || old.initialMessageId !== record.initialMessageId || old.callId !== record.callId
        || old.rootCallId !== record.rootCallId) return false
    if (record.version === 2 && (old.version !== 2 || JSON.stringify(old.previous) !== JSON.stringify(record.previous))) return false
    if (record.phase === 'bound') {
      if (old.phase !== 'reserved' || record.version === 2 && record.startSeq !== record.previous.throughSeq + 2) return false
    } else if (record.phase === 'child-ended') {
      if (old.phase !== 'bound' || record.startSeq !== old.startSeq || record.liveFromSeq > record.startSeq
        || record.throughSeq < record.startSeq) return false
    } else if (old.phase !== 'child-ended' || old.startSeq !== record.startSeq || old.liveFromSeq !== record.liveFromSeq
      || old.throughSeq !== record.throughSeq || old.entrySha256 !== record.entrySha256) return false
  }
  states.set(record.operationId, record)
  return true
}

/** Whether two references name the same command, request, attempt, and launch. */
function sameRef(left: CommandRef, right: CommandRef): boolean {
  return left.version === right.version && left.commandId === right.commandId && left.requestId === right.requestId
    && left.attemptId === right.attemptId && left.launchId === right.launchId
}

/** Key a turn by its session and start position; the numeric prefix makes it unambiguous. */
function turnKey(session: SessionId, startSeq: SessionSeq): string {
  return `${startSeq}:${session}`
}

/**
 * Derive the state that a restarted root inherits from its stored records.
 * A command without a consistent cut stays unresolved, whatever follows it;
 * `abandoned` is reported but releases nothing.
 * Trusted decoded reducer for internal callers and fixtures; untrusted storage must use recoverEncodedPriorCommand.
 * @param records - parsed managed-command records in root log order.
 * @returns the first unresolved command, otherwise the last cut command, otherwise none.
 */
export function recoverPriorCommand(records: Iterable<ManagedCommandRecord | ManagedCommandParticipant>): PriorCommandState {
  const recovery = createPriorCommandRecovery()
  for (const record of records) if (recovery.accept(record).done) break
  return recovery.finish()
}

/**
 * Incremental causal recovery with the same transitions as batch recovery.
 * @returns one single-use input reducer; finish seals its retained result.
 */
export function createPriorCommandRecovery(): PriorCommandRecovery {
  let prior: PriorCommandState = { state: 'none' }
  let active: {
    ref: CommandRef
    messageId: MessageId
    operations: Map<OperationId, OperationSubject>
    participants: Map<OperationId, ManagedCommandParticipant>
    causes: Map<OperationId, OperationCause>
    seenOperations: Set<OperationId>
    turns: Map<string, TurnStart & { endSeq?: SessionSeq }>
    records: number
    stopping: boolean
  } | undefined
  let finished = false
  function accept(record: ManagedCommandRecord | ManagedCommandParticipant): { readonly done: boolean } {
    if (finished) throw new HarnessError('managed-command recovery is finished', 'MANAGED_COMMAND_RECOVERY_FINISHED')
    if (prior.state === 'unresolved') return { done: true }
    if ('op' in record && record.op === 'opened' && active === undefined) {
      active = {
        ref: record.ref, messageId: record.messageId, operations: new Map(),
        participants: new Map(), causes: new Map(), seenOperations: new Set(),
        turns: new Map(), records: 1, stopping: false,
      }
      return { done: false }
    }
    if (active === undefined || ('op' in record && record.op === 'opened') || !sameRef(active.ref, record.ref)) {
      prior = { state: 'unresolved', ref: active?.ref ?? record.ref, abandoned: false }
      return { done: true }
    }
    if (++active.records > MANAGED_COMMAND_LIMITS.records) {
      prior = { state: 'unresolved', ref: active.ref, abandoned: false }
      return { done: true }
    }
    if ('phase' in record) {
      if (!advanceParticipant(active.participants, record,
        active.operations.get(record.operationId), active.causes.get(record.operationId), active.operations)) {
        prior = { state: 'unresolved', ref: active.ref, abandoned: false }
      }
      return { done: prior.state === 'unresolved' }
    }
    let consistent = true
    switch (record.op) {
      case 'admitted': {
        const cause = record.cause
        let attributed = false
        if (cause.kind === 'prompt') {
          attributed = active.seenOperations.size === 0 && cause.requestId === active.ref.requestId
            && record.subject.kind === 'delivery' && record.subject.messageId === active.messageId
        } else if (cause.kind === 'operation') {
          attributed = active.operations.has(cause.operationId)
        } else {
          const parent = active.turns.get(turnKey(cause.sessionId, cause.turnStartSeq))
          attributed = parent !== undefined && parent.endSeq === undefined
        }
        consistent = !active.stopping && attributed && !active.seenOperations.has(record.operationId)
          && active.seenOperations.size < MANAGED_COMMAND_LIMITS.operations
        if (consistent) {
          active.operations.set(record.operationId, record.subject)
          active.causes.set(record.operationId, record.cause)
          active.seenOperations.add(record.operationId)
        }
        break
      }
      case 'settled':
        consistent = (active.participants.get(record.operationId)?.phase ?? 'returned') === 'returned'
          && active.operations.delete(record.operationId) && record.result !== 'lost'
        break
      case 'turn-started': {
        const key = turnKey(record.sessionId, record.startSeq)
        consistent = !active.stopping && active.operations.has(record.operationId)
          && !active.turns.has(key) && active.turns.size < MANAGED_COMMAND_LIMITS.turns
        if (consistent) {
          const { sessionId, startSeq, messageId, operationId } = record
          active.turns.set(key, { sessionId, startSeq, messageId, operationId })
        }
        break
      }
      case 'turn-ended': {
        const turn = active.turns.get(turnKey(record.sessionId, record.startSeq))
        consistent = turn !== undefined && turn.endSeq === undefined && record.endSeq > record.startSeq
        if (consistent && turn !== undefined) turn.endSeq = record.endSeq
        break
      }
      case 'stopping':
        consistent = !active.stopping
        active.stopping = true
        break
      case 'abandoned':
        prior = { state: 'unresolved', ref: active.ref, abandoned: true }
        break
      case 'cut': {
        const turns = [...active.turns.values()]
        consistent = [...active.participants.values()].every(row => row.phase === 'returned')
          && active.operations.size === 0 && active.seenOperations.size > 0
          && active.seenOperations.size === record.operations
          && record.kind === (active.stopping ? 'stopped' : 'quiescent')
          && record.turns.length === turns.length && turns.every((turn, i) => {
          const retained = record.turns[i]
          return turn.endSeq !== undefined && retained !== undefined
              && turn.sessionId === retained.sessionId && turn.startSeq === retained.startSeq
              && turn.messageId === retained.messageId && turn.operationId === retained.operationId
              && turn.endSeq === retained.endSeq
        })
        if (!consistent) break
        const { ref, op: _op, ...cut } = record
        prior = { state: 'cut', ref, cut }
        active = undefined
        break
      }
      /* v8 ignore next 2 -- closed union. */
      default:
        assertNever(record, 'managed-command record')
    }
    if (!consistent && active !== undefined) prior = { state: 'unresolved', ref: active.ref, abandoned: false }
    return { done: prior.state === 'unresolved' }
  }
  return {
    accept,
    finish() {
      finished = true
      if (prior.state !== 'unresolved' && active !== undefined) prior = { state: 'unresolved', ref: active.ref, abandoned: false }
      return prior
    },
  }
}

const entrySchema = z.discriminatedUnion('type', [
  z.strictObject({ type: z.literal('managed-command/record'), seq: count, time: count, data: recordSchema }),
  z.strictObject({ type: z.literal('managed-command/participant'), seq: count, time: count, data: participantSchema }),
])

/** Fail closed without reflecting untrusted bytes in the error. */
function invalidEntry(): never {
  throw new ManagedCommandFormatError('entry', new z.ZodError([{ code: 'custom', path: [], message: 'Invalid required managed-command entry' }]))
}

/**
 * Recover required version 1 entries from exactly the UTF-8 JSONL bytes accounted.
 * @param entries - complete one-entry byte arrays including the final LF, in root log order.
 * @returns the same causal reducer's bounded prior state; an unresolved tail is not read.
 * @throws ManagedCommandFormatError for invalid framing, shape, positions or encoded limits.
 */
export function recoverEncodedPriorCommand(entries: Iterable<Uint8Array>): PriorCommandState {
  const recovery = createEncodedPriorCommandRecovery()
  for (const entry of entries) if (recovery.acceptEntry(entry).done) break
  return recovery.finish()
}

/**
 * Validate exact encoded entries incrementally before passing them to the same causal reducer.
 * @returns a bounded reader; callers must stop pulling input when `done` is true.
 */
export function createEncodedPriorCommandRecovery(): EncodedPriorCommandRecovery {
  const recovery = createPriorCommandRecovery()
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
  let previousSeq = -1
  let bytes = 0
  let count = 0
  let afterCut = false
  let done = false
  let finished = false
  return {
    acceptEntry(entry) {
      if (finished) invalidEntry()
      if (done) return { done: true }
      if (!(entry instanceof Uint8Array) || entry.byteLength === 0 || entry.byteLength > MANAGED_COMMAND_LIMITS.encodedBytes) invalidEntry()
      if (afterCut) { bytes = 0; count = 0; afterCut = false }
      bytes += entry.byteLength
      if (++count > MANAGED_COMMAND_LIMITS.records || bytes > MANAGED_COMMAND_LIMITS.encodedBytes) invalidEntry()
      let value: unknown
      try {
        const text = decoder.decode(entry)
        if (!text.endsWith('\n') || text.slice(0, -1).includes('\n') || text.includes('\r')) invalidEntry()
        value = JSON.parse(text.slice(0, -1))
      } catch { invalidEntry() }
      const parsed = entrySchema.safeParse(value)
      if (!parsed.success) invalidEntry()
      const envelope = parsed.data
      if (envelope.seq <= previousSeq || (previousSeq === -1 && (envelope.type !== 'managed-command/record' || envelope.data.op !== 'opened'))) invalidEntry()
      previousSeq = envelope.seq
      if (envelope.type === 'managed-command/record' && envelope.data.op === 'cut' && envelope.data.throughSeq !== envelope.seq - 1) invalidEntry()
      done = recovery.accept(envelope.data).done
      afterCut = !done && envelope.type === 'managed-command/record' && envelope.data.op === 'cut'
      return { done }
    },
    finish() {
      finished = true
      return recovery.finish()
    },
  }
}

type RecordBody = ManagedCommandRecord extends infer R ? R extends ManagedCommandRecord ? Omit<R, 'ref'> : never : never

interface PermitEntry {
  readonly identity: PermitIdentity
  readonly expiresAt: number
  readonly cancelTimer: () => void
  readonly decide: (decision: PermitDecision) => void
  granted: boolean
}

/**
 * Epoch time that never moves backwards: it follows the wall clock when that is
 * ahead and otherwise advances by monotonic elapsed time.
 */
class ForwardTime {
  readonly #ports: CommandPorts
  #wall: number
  #monotonic: number

  constructor(ports: CommandPorts) {
    this.#ports = ports
    this.#wall = ports.clock.wallNow()
    this.#monotonic = ports.clock.monotonicNow()
  }

  now(): number {
    const monotonic = this.#ports.clock.monotonicNow()
    this.#wall = Math.max(this.#ports.clock.wallNow(), this.#wall + monotonic - this.#monotonic)
    this.#monotonic = monotonic
    return this.#wall
  }
}

/**
 * One open command. {@link ManagedCommandRoot.open} creates it.
 *
 * The command stays open while any operation, attributed turn, or hold exists.
 * When the last one ends, the same synchronous call closes admission and
 * selects the cut, so a caller must admit a successor before settling its
 * parent. Every state change is synchronous; only durability is awaited.
 */
export class ManagedCommand {
  /** Exact identity of this command. */
  readonly ref: CommandRef
  /** Resolves once, with a durable cut or a permanent unresolved state; it has no timeout. */
  readonly result: Promise<CommandResult>
  /** Operation that delivers the opening prompt. */
  readonly promptOperationId: OperationId
  readonly #ports: CommandPorts
  readonly #abort: AbortController
  readonly #time: ForwardTime
  readonly #deadlineAt: number
  readonly #operations = new Map<OperationId, OperationSubject>()
  readonly #participants = new Map<OperationId, ManagedCommandParticipant>()
  readonly #causes = new Map<OperationId, OperationCause>()
  readonly #turns = new Map<string, TurnStart & { endSeq?: SessionSeq }>()
  readonly #permits = new Map<PermitId, PermitEntry>()
  readonly #finish: (result: CommandResult) => void
  #phase: CommandPhase = 'open'
  #stopCause: StopCause | undefined
  #failure: { readonly code: UnresolvedCode; readonly error?: unknown } | undefined
  #admitted = 0
  #openTurns = 0
  #holds = 0
  #records = 0
  #bytes = 0
  #cancelDeadline: () => void = () => {}

  /**
   * @param request - admitted opening request with a future deadline.
   * @param rootSessionId - session that receives the opening prompt.
   * @param ports - injected clock, journal, and authority.
   * @param abort - controller owned by this command; its signal reaches every effect.
   */
  constructor(request: OpenCommandRequest, rootSessionId: SessionId, ports: CommandPorts, abort: AbortController) {
    this.ref = Object.freeze({ ...request.ref })
    this.#ports = ports
    this.#abort = abort
    this.#deadlineAt = request.deadlineAt
    this.#time = new ForwardTime(ports)
    const { promise, resolve } = Promise.withResolvers<CommandResult>()
    this.result = promise
    this.#finish = resolve
    this.promptOperationId = brandString<OperationId>('operation-1')
    if (this.#append({ op: 'opened', deadlineAt: request.deadlineAt, messageId: request.messageId }) === undefined) return
    this.#admit(
      { kind: 'prompt', requestId: request.ref.requestId },
      { kind: 'delivery', sessionId: rootSessionId, messageId: request.messageId },
    )
    this.#armDeadline()
  }

  /** Current lifecycle phase; `sealed` means a cut was selected and awaits durability. */
  get phase(): CommandPhase {
    return this.#phase
  }

  /** Reason and original error of an unresolved command, for diagnostics. */
  get failure(): { readonly code: UnresolvedCode; readonly error?: unknown } | undefined {
    return this.#failure
  }

  /**
   * Record an operation before its effect starts. A refused operation must not start.
   * @param cause - open operation, or tool call in an open attributed turn, that requires the work.
   * @param subject - exact work the operation owns.
   * @returns the new operation id, or the refusal.
   */
  admit(cause: OperationCause, subject: OperationSubject): OperationAdmission {
    const closed = this.#closed()
    if (closed !== undefined) return { admitted: false, code: closed }
    if (!this.#attributed(cause)) return { admitted: false, code: 'unattributed' }
    return this.#admit(cause, subject)
  }

  /**
   * Append an explicitly owned participant phase through the same bounded ledger.
   * The owning journal may refuse a phase not issued by its retained H1 adapter.
   * @param record - exact participant transition for this command.
   * @returns whether the phase was recorded; refusal leaves the command unresolved.
   */
  recordParticipant(record: ManagedCommandParticipant): boolean {
    if (!this.#accounting() || !sameRef(record.ref, this.ref)) return false
    const parsed = parseManagedCommandParticipant(record)
    const next = new Map(this.#participants)
    if (!advanceParticipant(next, parsed, this.#operations.get(parsed.operationId),
      this.#causes.get(parsed.operationId), this.#operations)) return false
    if (this.#appendRecord(record) === undefined) return false
    this.#participants.set(parsed.operationId, parsed)
    return true
  }

  /**
   * Confirm the exact in-process writer owner for an adapter attachment.
   * @param journal - retained journal, never a reconstructed view.
   * @returns whether this command was constructed with that exact journal.
   */
  ownsJournal(journal: CommandJournal): boolean { return this.#ports.journal === journal }

  /**
   * Record that an operation ended. Unused permits of the operation are revoked.
   * @param id - operation to settle.
   * @param result - reported end; `lost` makes the command unresolved.
   * @returns whether this call settled the operation; false for an unknown or settled one, or a terminal command.
   */
  settle(id: OperationId, result: OperationResult): boolean {
    if (!this.#accounting() || !this.#operations.has(id)
      || (result !== 'lost' && (this.#participants.get(id)?.phase ?? 'returned') !== 'returned')) return false
    if (this.#append({ op: 'settled', operationId: id, result }) === undefined) return false
    this.#operations.delete(id)
    for (const entry of this.#permits.values()) {
      if (entry.identity.operationId === id) this.#deny(entry, 'operation-closed')
    }
    if (result === 'lost') this.#fail('operation-lost')
    else this.#sealIfEmpty()
    return true
  }

  /**
   * Record an attributed turn; it keeps the command open until {@link endTurn}.
   * @param turn - turn identity and the open operation whose input it takes.
   * @returns whether the turn was admitted. A refused turn must not run.
   */
  startTurn(turn: TurnStart): TurnAdmission {
    const closed = this.#closed()
    if (closed !== undefined) return { admitted: false, code: closed }
    if (!this.#operations.has(turn.operationId)) return { admitted: false, code: 'unattributed' }
    const key = turnKey(turn.sessionId, turn.startSeq)
    if (this.#turns.has(key)) return { admitted: false, code: 'duplicate' }
    if (this.#turns.size >= MANAGED_COMMAND_LIMITS.turns) return this.#overflow()
    const { sessionId, startSeq, messageId, operationId } = turn
    const start = { sessionId, startSeq, messageId, operationId }
    if (this.#append({ op: 'turn-started', ...start }) === undefined) return { admitted: false, code: 'unresolved' }
    this.#turns.set(key, start)
    this.#openTurns++
    return { admitted: true }
  }

  /**
   * Record the end of an attributed turn.
   * @param session - session that ran the turn.
   * @param startSeq - turn start position.
   * @param endSeq - turn end position.
   * @returns whether this call ended an open turn.
   */
  endTurn(session: SessionId, startSeq: SessionSeq, endSeq: SessionSeq): boolean {
    const turn = this.#turns.get(turnKey(session, startSeq))
    if (!this.#accounting() || turn === undefined || turn.endSeq !== undefined || endSeq <= startSeq) return false
    if (this.#append({ op: 'turn-ended', sessionId: session, startSeq, endSeq }) === undefined) return false
    turn.endSeq = endSeq
    this.#openTurns--
    this.#sealIfEmpty()
    return true
  }

  /**
   * Keep the command open across an in-memory wait that no operation represents.
   * A hold cannot attribute new work.
   * @returns the one-shot release, or the refusal.
   */
  hold(): HoldAdmission {
    const closed = this.#closed()
    if (closed !== undefined) return { admitted: false, code: closed }
    this.#holds++
    let held = true
    return {
      admitted: true,
      release: () => {
        if (!held) return
        held = false
        this.#holds--
        this.#sealIfEmpty()
      },
    }
  }

  /**
   * Ask the external authority for one single-use permit. A refusal, an
   * unreachable authority, or a missing answer also stops the command.
   * The permit expires at the end of the same bounded window as the wait.
   * @param id - open operation that needs the effect.
   * @param effect - exact effect class.
   * @returns the granted identity to pass to {@link dispatch}, or the refusal.
   */
  requestPermit(id: OperationId, effect: PermitEffect): Promise<PermitDecision> {
    const refused = this.#effectRefusal(id, effect)
    if (refused !== undefined) return Promise.resolve({ granted: false, code: refused })
    if (this.#permits.size >= MANAGED_COMMAND_LIMITS.outstandingPermits) {
      this.#fail('capacity-exceeded')
      return Promise.resolve({ granted: false, code: 'unresolved' })
    }
    const identity: PermitIdentity = { ref: this.ref, permitId: brandString<PermitId>(randomUUID()), operationId: id, effect }
    const window = Math.min(MANAGED_COMMAND_LIMITS.permitWaitMs, this.#deadlineAt - this.#time.now())
    const { promise, resolve } = Promise.withResolvers<PermitDecision>()
    const entry: PermitEntry = {
      identity,
      expiresAt: this.#ports.clock.monotonicNow() + window,
      cancelTimer: this.#ports.clock.schedule(window, () => { this.#expire(entry) }),
      decide: resolve,
      granted: false,
    }
    this.#permits.set(identity.permitId, entry)
    try {
      this.#ports.authority.publish(identity)
    } catch (_publishFailure) {
      // The authority never received a usable request, which is the same state as a lost lease.
      this.#denyAndStop(entry, 'authority-unreachable')
    }
    return promise
  }

  /**
   * Apply one external answer. A later refusal revokes a grant that was not yet used.
   * @param answer - answer repeating the complete permit identity.
   * @returns whether the answer changed a live permit; late, repeated, and mismatched answers do not.
   */
  answerPermit(answer: PermitAnswer): boolean {
    const entry = this.#permits.get(answer.permitId)
    if (entry === undefined || !this.#matches(entry, answer)) return false
    if (this.#closed() !== undefined) return false
    if (!answer.allow) {
      this.#denyAndStop(entry, 'refused')
      return true
    }
    if (entry.granted) return false
    if (this.#expired(entry)) {
      this.#expire(entry)
      return false
    }
    entry.granted = true
    entry.decide({ granted: true, permit: entry.identity })
    return true
  }

  /**
   * Consume a permit and start its effect in the same synchronous call. Call it
   * after all awaited preparation, immediately at the external effect. An
   * authority change after this check can only abort the signal.
   * @param permit - granted identity.
   * @param effect - starts the effect; it must pass the signal to the work and is never called after a refusal.
   * @returns the effect's return value, or the refusal. An exception from `effect` propagates and the permit stays spent.
   */
  dispatch<T>(permit: PermitIdentity, effect: (signal: AbortSignal) => T): DispatchOutcome<T> {
    const refused = this.#effectRefusal(permit.operationId, permit.effect)
    if (refused !== undefined) return { dispatched: false, code: refused }
    const entry = this.#permits.get(permit.permitId)
    if (entry === undefined || !entry.granted || !this.#matches(entry, permit)) return { dispatched: false, code: 'not-granted' }
    if (this.#expired(entry)) {
      this.#expire(entry)
      return { dispatched: false, code: 'timed-out' }
    }
    this.#remove(entry)
    return { dispatched: true, value: effect(this.#abort.signal) }
  }

  /**
   * Close admission, revoke permits, and abort managed work before returning.
   * The first stop wins; a cut that was already selected wins over any stop.
   * @param request - exact command and stop cause.
   * @returns the state after the request; stopping work may still be unsettled.
   */
  stop(request: StopCommandRequest): StopState {
    if (!sameRef(request.ref, this.ref)) return 'wrong-command'
    this.#stop(request.stopId, request.cause)
    switch (this.#phase) {
      case 'stopping': return 'stopping'
      case 'sealed': return 'cut-sealed'
      case 'cut': return 'cut'
      case 'unresolved': return 'unresolved'
      /* v8 ignore next 2 -- #stop always leaves the open phase. */
      case 'open': throw /* plain-error: The synchronous stop transition cannot leave the open phase. */ new Error('stop left the command open')
      /* v8 ignore next -- closed union. */
      default: return assertNever(this.#phase, 'managed-command phase')
    }
  }

  /**
   * Declare that the stop owner has finished every cancellation and drain it
   * can perform. Work still unsettled then makes the command unresolved.
   */
  concludeStop(): void {
    if (this.#phase === 'stopping') this.#fail('work-unsettled')
  }

  /** Admit without attribution checks; the opening prompt has no earlier cause. */
  #admit(cause: OperationCause, subject: OperationSubject): OperationAdmission {
    if (this.#admitted >= MANAGED_COMMAND_LIMITS.operations) return this.#overflow()
    const id = brandString<OperationId>(`operation-${this.#admitted + 1}`)
    if (this.#append({ op: 'admitted', operationId: id, cause, subject }) === undefined) {
      return { admitted: false, code: 'unresolved' }
    }
    this.#admitted++
    this.#operations.set(id, subject)
    this.#causes.set(id, cause)
    return { admitted: true, operationId: id }
  }

  #attributed(cause: OperationCause): boolean {
    switch (cause.kind) {
      // The one prompt operation is admitted by the constructor.
      case 'prompt': return false
      case 'operation': return this.#operations.has(cause.operationId)
      case 'tool': {
        const turn = this.#turns.get(turnKey(cause.sessionId, cause.turnStartSeq))
        return turn !== undefined && turn.endSeq === undefined
      }
      /* v8 ignore next -- closed union. */
      default: return assertNever(cause, 'operation cause')
    }
  }

  /** Whether settlements still affect the result. */
  #accounting(): boolean {
    return this.#phase === 'open' || this.#phase === 'stopping'
  }

  /** Enforce abort and deadline now; undefined means admission is open. */
  #closed(): Exclude<AdmissionRefusal, 'unattributed' | 'duplicate'> | undefined {
    if (this.#phase === 'open') {
      if (this.#abort.signal.aborted) this.#fail('aborted-externally')
      else if (this.#time.now() >= this.#deadlineAt) this.#stop(brandString<StopId>(randomUUID()), 'deadline-exceeded')
      else return undefined
    }
    if (this.#phase === 'unresolved') return 'unresolved'
    return this.#stopCause === 'deadline-exceeded' ? 'deadline-exceeded' : 'sealed'
  }

  #effectRefusal(id: OperationId, effect: PermitEffect): PermitRefusal | undefined {
    const closed = this.#closed()
    if (closed !== undefined) return closed
    const subject = this.#operations.get(id)
    if (subject === undefined) return 'operation-closed'
    if ((effect === 'job' || effect === 'activation') && subject.kind !== effect) return 'effect-mismatch'
    return undefined
  }

  #matches(entry: PermitEntry, presented: PermitIdentity): boolean {
    return sameRef(presented.ref, this.ref) && presented.operationId === entry.identity.operationId
      && presented.effect === entry.identity.effect
  }

  #expired(entry: PermitEntry): boolean {
    return this.#ports.clock.monotonicNow() >= entry.expiresAt
  }

  #expire(entry: PermitEntry): void {
    if (!this.#permits.has(entry.identity.permitId)) return
    // The deadline clips the wait, so it takes precedence as the stop cause.
    if (this.#closed() !== undefined) return
    if (entry.granted) this.#remove(entry)
    else this.#denyAndStop(entry, 'timed-out')
  }

  #remove(entry: PermitEntry): void {
    entry.cancelTimer()
    this.#permits.delete(entry.identity.permitId)
  }

  #deny(entry: PermitEntry, code: PermitRefusal): void {
    this.#remove(entry)
    entry.decide({ granted: false, code })
  }

  #denyAndStop(entry: PermitEntry, code: PermitRefusal): void {
    this.#deny(entry, code)
    this.#stop(brandString<StopId>(randomUUID()), 'lease-lost')
  }

  #denyAll(code: PermitRefusal): void {
    for (const entry of this.#permits.values()) this.#deny(entry, code)
  }

  #armDeadline(): void {
    if (this.#phase !== 'open') return
    const delay = Math.min(MAX_TIMER_MS, Math.max(0, Math.ceil(this.#deadlineAt - this.#time.now())))
    this.#cancelDeadline = this.#ports.clock.schedule(delay, () => {
      if (this.#closed() === undefined) this.#armDeadline()
    })
  }

  #stop(id: StopId, cause: StopCause): void {
    if (this.#phase !== 'open') return
    this.#phase = 'stopping'
    this.#stopCause = cause
    this.#cancelDeadline()
    this.#denyAll(cause === 'deadline-exceeded' ? 'deadline-exceeded' : 'sealed')
    this.#append({ op: 'stopping', stopId: id, cause })
    this.#abort.abort(cause)
    this.#sealIfEmpty()
  }

  #overflow(): { admitted: false; code: 'unresolved' } {
    this.#fail('capacity-exceeded')
    return { admitted: false, code: 'unresolved' }
  }

  #fail(code: UnresolvedCode, error?: unknown): void {
    if (this.#phase === 'unresolved') return
    this.#phase = 'unresolved'
    this.#failure = { code, error }
    this.#cancelDeadline()
    this.#denyAll('unresolved')
    this.#finish({ state: 'unresolved', code })
    this.#abort.abort(code)
  }

  /** Append within the aggregate bounds; undefined means the command became unresolved. */
  #append(body: RecordBody): SessionSeq | undefined {
    return this.#appendRecord({ ref: this.ref, ...body })
  }

  #appendRecord(record: ManagedCommandRecord | ManagedCommandParticipant): SessionSeq | undefined {
    /* v8 ignore next 4 -- the operation and turn ceilings currently permit fewer than 8192 records. */
    if (this.#records >= MANAGED_COMMAND_LIMITS.records) {
      this.#fail('capacity-exceeded')
      return undefined
    }
    try {
      const participantPort = this.#ports.journal.participants
      const entryBytes = 'phase' in record
        ? participantPort?.encodedBytes(record)
        : this.#ports.journal.encodedBytes(record)
      if (entryBytes === undefined) throw new HarnessError('Participant journal is unavailable', 'MANAGED_COMMAND_PARTICIPANT')
      const bytes = this.#bytes + entryBytes
      if (!Number.isSafeInteger(entryBytes) || entryBytes <= 0 || bytes > MANAGED_COMMAND_LIMITS.encodedBytes) {
        this.#fail('capacity-exceeded')
        return undefined
      }
      let position: SessionSeq
      if ('phase' in record) {
        if (participantPort === undefined) throw new HarnessError('Participant journal is unavailable', 'MANAGED_COMMAND_PARTICIPANT')
        position = participantPort.append(record)
      } else position = this.#ports.journal.append(record)
      this.#records++
      this.#bytes = bytes
      return position
    } catch (error) {
      this.#fail('append-failed', error)
      return undefined
    }
  }

  /** Select the cut synchronously when nothing tracked remains. */
  #sealIfEmpty(): void {
    if (!this.#accounting() || this.#operations.size > 0 || this.#openTurns > 0 || this.#holds > 0
      || [...this.#participants.values()].some(row => row.phase !== 'returned')) return
    if (this.#phase === 'open' && this.#closed() !== undefined) return
    const kind = this.#phase === 'open' ? 'quiescent' : 'stopped'
    this.#phase = 'sealed'
    this.#cancelDeadline()
    void this.#writeCut(kind)
  }

  /** Flush participating work, append the cut, and flush again; every failure is contained as unresolved. */
  async #writeCut(kind: CommandCut['kind']): Promise<void> {
    if (!await this.#flush()) return
    let throughSeq: SessionSeq
    try {
      throughSeq = this.#ports.journal.position()
    } catch (error) {
      this.#fail('append-failed', error)
      return
    }
    const cut: CommandCut = {
      kind,
      certifies: 'tracked-operations',
      throughSeq,
      turns: [...this.#turns.values()].flatMap(({ endSeq, ...turn }) => endSeq === undefined ? [] : [{ ...turn, endSeq }]),
      operations: this.#admitted,
    }
    const cutSeq = this.#append({ op: 'cut', ...cut })
    if (cutSeq === undefined || !await this.#flush()) return
    this.#phase = 'cut'
    this.#finish({ state: 'cut', cut, cutSeq, durable: true })
  }

  async #flush(): Promise<boolean> {
    try {
      if (await this.#ports.journal.flush()) return true
      this.#fail('flush-failed')
    } catch (error) {
      this.#fail('flush-failed', error)
    }
    return false
  }
}

/**
 * Owner of the single command slot of one root session. An unresolved command,
 * live or recovered, blocks the root permanently; `abandoned` does not change that.
 */
export class ManagedCommandRoot {
  readonly #sessionId: SessionId
  readonly #ports: CommandPorts
  readonly #prior: PriorCommandState
  #current: ManagedCommand | undefined

  /**
   * @param sessionId - root session that owns the ledger.
   * @param ports - injected clock, journal, and authority.
   * @param prior - state recovered from this root's stored records.
   */
  constructor(sessionId: SessionId, ports: CommandPorts, prior: PriorCommandState) {
    this.#sessionId = sessionId
    this.#ports = ports
    this.#prior = prior
  }

  /** Most recently opened command, including a terminal one. */
  get current(): ManagedCommand | undefined {
    return this.#current
  }

  /**
   * Open a command and admit its prompt before the caller delivers that prompt.
   * Request identity is compared with the most recent command only.
   * @param request - parsed opening request.
   * @param abort - fresh controller for the command's managed work.
   * @returns the command, or a refusal after which the prompt must not be delivered.
   */
  open(request: OpenCommandRequest, abort: AbortController):
    | { readonly opened: true; readonly command: ManagedCommand }
    | { readonly opened: false; readonly code: OpenRefusal } {
    const phase = this.#current?.phase
    if (phase === 'unresolved' || (phase === undefined && this.#prior.state === 'unresolved')) {
      return { opened: false, code: 'prior-unresolved' }
    }
    const last = this.#current?.ref ?? (this.#prior.state === 'none' ? undefined : this.#prior.ref)
    if (last !== undefined && last.requestId === request.ref.requestId) {
      return { opened: false, code: sameRef(last, request.ref) ? 'duplicate-request' : 'request-conflict' }
    }
    if (phase !== undefined && phase !== 'cut') return { opened: false, code: 'busy' }
    if (this.#ports.clock.wallNow() >= request.deadlineAt) return { opened: false, code: 'deadline-exceeded' }
    const command = new ManagedCommand(request, this.#sessionId, this.#ports, abort)
    this.#current = command
    return command.phase === 'unresolved' ? { opened: false, code: 'unresolved' } : { opened: true, command }
  }
}
