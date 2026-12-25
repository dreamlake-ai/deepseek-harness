/** Managed root records and explicitly admitted direct children on existing owning writers. @module */
import { createHash } from 'node:crypto'
import { TextDecoder, isDeepStrictEqual } from 'node:util'
import { HarnessError } from '@deepseek-ai/dsh-error'
import { SessionSeq, SessionLogOffset } from '@deepseek-ai/dsh-session'
import type { Session, SessionEvent, SessionId } from '@deepseek-ai/dsh-session'
import type { SessionDurableAck, SessionPersistence } from '@deepseek-ai/dsh-session-persistence'
import { SessionStore } from '@deepseek-ai/dsh-session-store'
import type { PreparedSessionAppend } from '@deepseek-ai/dsh-session-store'
import type { SubagentAdmissionRequest, SubagentChildBinding, SubagentReturnTicket, SubagentCompletionReceipt } from '@deepseek-ai/dsh-subagent'
import { MANAGED_COMMAND_LIMITS, createEncodedPriorCommandRecovery, parseManagedCommandParticipant, parseManagedCommandRecord } from './index.ts'
import type {
  ChildAdmissionFactory, ChildParticipantResolver, CommandJournal, ManagedCommandParticipant,
  ManagedCommandRecord, OperationId, SessionCommandJournalRecovery,
} from './types.ts'

/** A journal cannot establish its required owning-writer preconditions. */
export class ManagedCommandJournalError extends HarnessError {
  constructor() { super('Managed-command journal is unavailable or no longer current', 'MANAGED_COMMAND_JOURNAL') }
}
function digest(bytes: Uint8Array): string { return createHash('sha256').update(bytes).digest('hex') }

/** Refuse foreign sessions except explicitly bound direct participants. */
function assertRoot(record: ManagedCommandRecord, root: SessionId, children = new Set<SessionId>(), activation?: SessionId): void {
  const allowed = (id: SessionId): boolean => id === root || children.has(id)
  if (record.op === 'admitted') {
    if (record.cause.kind === 'tool' && !allowed(record.cause.sessionId)) throw new ManagedCommandJournalError()
    const subject = record.subject
    if ((subject.kind === 'activation' && subject.childId !== activation)
      || ((subject.kind === 'job' || subject.kind === 'delivery') && !allowed(subject.sessionId))) throw new ManagedCommandJournalError()
  } else if ((record.op === 'turn-started' || record.op === 'turn-ended') && !allowed(record.sessionId)) {
    throw new ManagedCommandJournalError()
  } else if (record.op === 'cut' && record.turns.some(turn => !allowed(turn.sessionId))) throw new ManagedCommandJournalError()
}

type Returned = Extract<ManagedCommandParticipant, { phase: 'returned' }>
type Ended = Extract<ManagedCommandParticipant, { phase: 'child-ended' }>

/**
 * Recover the root and explicitly resolved direct children before exposing append authority.
 * Normal full restoration, materialization and announcement are prerequisites.
 * With no participants option, activation and foreign-session records refuse as before.
 * @param session - exact restored and announced root Session.
 * @param persistence - its owning persistence service.
 * @param options - cancellation and optional explicit child recovery authority.
 * @returns stable prior state and owned journal, or unresolved history without a journal.
 * @throws when a writer, bounded reader, required history or child proof refuses.
 */
export async function createSessionCommandJournal(
  session: Session, persistence: SessionPersistence,
  options?: { readonly signal?: AbortSignal; readonly participants?: ChildParticipantResolver; readonly owner?: { assertCurrent(): void } },
): Promise<SessionCommandJournalRecovery> {
  const owner = options?.owner
  owner?.assertCurrent()
  const signal = options?.signal
  signal?.throwIfAborted()
  const selected = persistence.durableLog(session)
  if (selected?.recoveryEntries === undefined) throw new ManagedCommandJournalError()
  const view = selected, recoveryEntries = selected.recoveryEntries.bind(selected)
  const sequence = session.seq, recovery = createEncodedPriorCommandRecovery()
  const decoder = new TextDecoder('utf-8', { fatal: true })
  const restored = new Map<OperationId, ManagedCommandParticipant>()
  const parentRows = new Map<number, { digest: string; messageIds: readonly string[] }>()
  const latestChildren = new Map<SessionId, Returned>()
  const activations = new Set<OperationId>(), childChecks: { verify: () => Promise<void>; assertCurrent: () => void }[] = []
  const rootHash = createHash('sha256')
  let scannedBytes = 0, scannedRows = 0
  function account(row: Uint8Array): void {
    scannedBytes += row.byteLength; scannedRows++
    if (scannedBytes > MANAGED_COMMAND_LIMITS.encodedBytes || scannedRows > MANAGED_COMMAND_LIMITS.records) {
      throw new ManagedCommandJournalError()
    }
  }
  function children(states: Map<OperationId, ManagedCommandParticipant>, completed = false): Set<SessionId> {
    return new Set([...states.values()].filter(row => completed || row.phase === 'bound').map(row => row.childSessionId))
  }
  for await (const row of recoveryEntries(signal === undefined ? undefined : { signal })) {
    signal?.throwIfAborted()
    if (options?.participants !== undefined) { account(row); rootHash.update(row) }
    let value: unknown
    try { value = JSON.parse(decoder.decode(row)) } catch { throw new ManagedCommandJournalError() }
    if (typeof value !== 'object' || value === null || !('type' in value)) throw new ManagedCommandJournalError()
    if (options?.participants !== undefined && value.type === 'agent/inbox/spliced') {
      const event = await exactRestoredRow(session, row)
      if (event.type !== 'agent/inbox/spliced') throw new ManagedCommandJournalError()
      parentRows.set(event.seq, { digest: digest(row), messageIds: event.data.inserted.map(message => message.id) })
    }
    if (value.type !== 'managed-command/record' && value.type !== 'managed-command/participant') continue
    const { done } = recovery.acceptEntry(row)
    if (!('data' in value)) throw new ManagedCommandJournalError()
    if (value.type === 'managed-command/participant') {
      if (options?.participants === undefined) throw new ManagedCommandJournalError()
      const participant = parseManagedCommandParticipant(value.data)
      if (participant.rootSessionId !== session.id || participant.parentSessionId !== session.id) throw new ManagedCommandJournalError()
      restored.set(participant.operationId, participant)
      if (participant.phase === 'returned' && !done) {
        const parent = parentRows.get(participant.parentEventSeq)
        if (parent?.digest !== participant.parentEntrySha256 || !parent.messageIds.includes(participant.messageId)) {
          throw new ManagedCommandJournalError()
        }
        latestChildren.set(participant.childSessionId, participant)
      }
    } else {
      const record = parseManagedCommandRecord(value.data)
      if (record.op === 'opened') { restored.clear(); activations.clear() }
      const activation = record.op === 'admitted' && record.subject.kind === 'activation' && options?.participants !== undefined
        ? record.subject.childId : undefined
      assertRoot(record, session.id, children(restored, record.op === 'cut'), activation)
      if (activation !== undefined && record.op === 'admitted') activations.add(record.operationId)
      if (record.op === 'cut' && [...activations].some(id => restored.get(id)?.phase !== 'returned')) throw new ManagedCommandJournalError()
    }
    if (done) break
  }
  signal?.throwIfAborted()
  const prior = recovery.finish()
  if (prior.state === 'unresolved') return { status: 'unresolved', prior }
  for (const participant of latestChildren.values()) {
    if (options?.participants === undefined) throw new ManagedCommandJournalError()
    childChecks.push(await verifyRestoredChild(participant, options.participants, account, signal))
  }
  if (session.seq !== sequence || persistence.durableLog(session) === undefined) throw new ManagedCommandJournalError()
  const rootEnd = sequence > 0 ? (await session.readEvents(SessionLogOffset(sequence - 1), sequence))[0] : undefined
  for (const check of childChecks) await check.verify()
  if (childChecks.length > 0) {
    const finalRootHash = createHash('sha256')
    for await (const row of recoveryEntries(signal === undefined ? undefined : { signal })) {
      signal?.throwIfAborted(); account(row); finalRootHash.update(row)
    }
    if (finalRootHash.digest('hex') !== rootHash.digest('hex')) throw new ManagedCommandJournalError()
  }
  for (const check of childChecks) check.assertCurrent()
  signal?.throwIfAborted()
  if (session.seq !== sequence) throw new ManagedCommandJournalError()
  if (rootEnd !== undefined) view.encodedEntry(rootEnd)

  type Candidate = PreparedSessionAppend<'managed-command/record'> | PreparedSessionAppend<'managed-command/participant'>
  let pending: { record: ManagedCommandRecord | ManagedCommandParticipant; candidate: Candidate } | undefined
  let last: SessionEvent<'managed-command/record'> | SessionEvent<'managed-command/participant'> | undefined
  let expectedParticipant: ManagedCommandParticipant | undefined, expectedActivation: SubagentAdmissionRequest | undefined
  const live = new Map<OperationId, ManagedCommandParticipant>(), finalChecks: (() => void)[] = []
  const seenChildren = new Set<SessionId>(), seenRuns = new Set<string>()
  function prepare(record: ManagedCommandRecord | ManagedCommandParticipant): number {
    signal?.throwIfAborted()
    if (pending !== undefined) { pending = undefined; throw new ManagedCommandJournalError() }
    let candidate: Candidate
    if ('phase' in record) {
      if (record !== expectedParticipant) throw new ManagedCommandJournalError()
      candidate = SessionStore.prepareAppend(session, 'managed-command/participant', record)
    } else {
      if (record.op === 'opened') {
        if ([...live.values()].some(row => row.phase !== 'returned')) throw new ManagedCommandJournalError()
        live.clear(); finalChecks.length = 0; seenChildren.clear(); seenRuns.clear()
      }
      assertRoot(record, session.id, children(live, record.op === 'cut'), expectedActivation?.childId)
      candidate = SessionStore.prepareAppend(session, 'managed-command/record', record)
    }
    const encoded = view.encodedEntry(candidate.event)
    pending = { record, candidate }
    return encoded.byteLength
  }
  function append(record: ManagedCommandRecord | ManagedCommandParticipant): SessionSeq {
    const prepared = pending; pending = undefined
    signal?.throwIfAborted()
    if (prepared === undefined || prepared.record !== record) throw new ManagedCommandJournalError()
    view.encodedEntry(prepared.candidate.event)
    last = prepared.candidate.commit()
    if ('phase' in record) live.set(record.operationId, parseManagedCommandParticipant(record))
    return last.seq
  }
  async function acknowledgePrefix(): Promise<void> {
    signal?.throwIfAborted(); owner?.assertCurrent()
    if (pending !== undefined || last === undefined) throw new ManagedCommandJournalError()
    const event = last
    view.encodedEntry(event)
    const ack = await view.acknowledge()
    signal?.throwIfAborted(); owner?.assertCurrent()
    view.encodedEntry(event); view.encodedEntry(ack.through)
    if (ack.liveFromSeq > event.seq || ack.through.seq < event.seq) throw new ManagedCommandJournalError()
  }
  const journal: CommandJournal = {
    ...(options?.participants === undefined ? {} : { participants: { encodedBytes: prepare, append } }),
    encodedBytes: prepare, append,
    position() {
      signal?.throwIfAborted()
      if (session.seq === 0) throw new ManagedCommandJournalError()
      return SessionSeq(session.seq - 1)
    },
    async flush() {
      owner?.assertCurrent()
      signal?.throwIfAborted()
      if (pending !== undefined) throw new ManagedCommandJournalError()
      for (const check of finalChecks) check()
      const end = session.seq, exact = last?.seq === end - 1 ? last : undefined
      const ack = await view.acknowledge()
      signal?.throwIfAborted(); owner?.assertCurrent(); view.encodedEntry(ack.through)
      for (const check of finalChecks) check()
      return session.seq === end && ack.through.seq === end - 1 && (exact === undefined || ack.through === exact)
    },
  }
  const createChildAdmission: ChildAdmissionFactory = (command, root, subagents, authorize, hooks) => {
    if (!command.ownsJournal(journal) || root.session !== session || root.id !== session.id) throw new ManagedCommandJournalError()
    const requests = new Map<SubagentAdmissionRequest, { operationId: OperationId; cause: Extract<import('./types.ts').OperationCause, { kind: 'tool' }>; binding?: SubagentChildBinding }>()
    const returned = new Map<SessionId, {
      binding: SubagentChildBinding
      receipt: SubagentCompletionReceipt
      row: Returned
      prefixSha256: string
    }>()
    function current(request: SubagentAdmissionRequest, newEffect = true): void {
      signal?.throwIfAborted()
      const cause = authorize(request, newEffect), retained = requests.get(request)
      if (retained !== undefined && (cause.turnStartSeq !== retained.cause.turnStartSeq || cause.sessionId !== retained.cause.sessionId
        || cause.callId !== retained.cause.callId || cause.rootCallId !== retained.cause.rootCallId)) throw new ManagedCommandJournalError()
      if (root.session !== session || request.root !== root || request.parent !== root || request.session !== session
        || root.ctx.agents.get(root.id) !== root || request.delivery !== 'parent' || request.provider.continuable !== true
        || cause.sessionId !== session.id || cause.callId !== request.toolCall.callId || cause.rootCallId !== request.toolCall.rootCallId
        || !command.ownsJournal(journal) || (newEffect && command.phase !== 'open')
        || command.phase === 'unresolved' || command.phase === 'cut') throw new ManagedCommandJournalError()
      if (newEffect) request.signal.throwIfAborted()
    }
    function record(value: ManagedCommandParticipant): void {
      expectedParticipant = value
      try { if (!command.recordParticipant(value)) throw new ManagedCommandJournalError() }
      finally { expectedParticipant = undefined }
    }
    async function flush(): Promise<void> { await acknowledgePrefix() }
    return {
      assertCurrent(request) { current(request, false) },
      continuation(childId) {
        const previous = returned.get(childId)
        if (previous === undefined || previous.row.version !== 1 || command.phase !== 'open') return undefined
        current(previous.binding.request, false)
        return Object.freeze({ binding: previous.binding, receipt: previous.receipt })
      },
      async prepare(request) {
        current(request)
        const previous = returned.get(request.childId), continuation = request.continuation
        if (requests.has(request) || seenRuns.has(request.runId)
          || (continuation === undefined ? seenChildren.has(request.childId) : previous === undefined
            || previous.row.version !== 1 || previous.binding !== continuation.binding || previous.receipt !== continuation.receipt
            || previous.receipt.state !== 'joined' || !seenChildren.has(request.childId))) {
          throw new ManagedCommandJournalError()
        }
        seenChildren.add(request.childId); seenRuns.add(request.runId)
        const cause = authorize(request)
        expectedActivation = request
        let admitted: ReturnType<typeof command.admit>
        try { admitted = command.admit(cause, { kind: 'activation', childId: request.childId }) }
        finally { expectedActivation = undefined }
        if (!admitted.admitted) throw new ManagedCommandJournalError()
        const operationId = admitted.operationId
        const retained: { operationId: OperationId; cause: typeof cause; binding?: SubagentChildBinding } = {
          operationId, cause: Object.freeze({ ...cause }),
        }
        requests.set(request, retained)
        const version = previous === undefined ? { version: 1 as const } : { version: 2 as const, previous: {
          operationId: previous.row.operationId, runId: previous.row.runId, initialMessageId: previous.row.initialMessageId,
          messageId: previous.row.messageId, parentEventSeq: previous.row.parentEventSeq, parentEntrySha256: previous.row.parentEntrySha256,
          startSeq: previous.row.startSeq, liveFromSeq: previous.row.liveFromSeq, throughSeq: previous.row.throughSeq,
          entrySha256: previous.row.entrySha256, prefixSha256: previous.prefixSha256,
        } }
        // Consume eligibility before the first asynchronous permission request; uncertainty never restores it.
        returned.delete(request.childId)
        const identity = { ...version, ref: command.ref, operationId, runId: request.runId,
          rootSessionId: session.id, parentSessionId: session.id, childSessionId: request.childId,
          initialMessageId: request.initialMessage.id, callId: request.toolCall.callId, rootCallId: request.toolCall.rootCallId }
        let ticket: SubagentReturnTicket | undefined, end: Ended | undefined, childAck: SessionDurableAck | undefined
        let parentEvent: SessionEvent<'agent/inbox/spliced'> | undefined, parentAck: SessionDurableAck | undefined
        let startUsed = false, publicationUsed = false, publicationJoined = false, duplicatePublication = false
        let completed: SubagentCompletionReceipt | undefined, prefixSha256: string | undefined
        let restorationVerified = continuation === undefined
        const unknown = (): void => { command.settle(operationId, 'lost') }
        try {
          record({ ...identity, phase: 'reserved' })
          await flush(); current(request)
          const permit = await command.requestPermit(operationId, 'activation')
          current(request)
          if (!permit.granted) throw new ManagedCommandJournalError()
          const assertBinding = (): SubagentChildBinding => {
            const binding = retained.binding
            if (binding === undefined || binding.request !== request || binding.session.id !== request.childId
              || binding.child.session !== binding.session || root.ctx.agents.get(request.childId) !== binding.child) {
              throw new ManagedCommandJournalError()
            }
            return binding
          }
          return {
            start(starter) {
              current(request)
              if (startUsed) throw new ManagedCommandJournalError()
              startUsed = true
              const result = command.dispatch(permit.permit, starter)
              if (!result.dispatched) throw new ManagedCommandJournalError()
              return result.value
            },
            participant: {
              async restored(binding) {
                try {
                  current(request)
                  if (!startUsed || restorationVerified || previous === undefined || binding.request !== request
                    || !isDeepStrictEqual(binding.session.header, previous.binding.session.header)) throw new ManagedCommandJournalError()
                  let rows = 0, bytes = 0
                  const resolver = { resolve: () => Promise.resolve({ session: binding.session, persistence }) }
                  const check = await verifyRestoredChild(previous.row, resolver, (row) => {
                    rows++; bytes += row.byteLength
                    if (rows > MANAGED_COMMAND_LIMITS.records || bytes > MANAGED_COMMAND_LIMITS.encodedBytes) {
                      throw new ManagedCommandJournalError()
                    }
                  }, request.signal, previous.prefixSha256)
                  await check.verify(); current(request); check.assertCurrent()
                  restorationVerified = true
                } catch (error) { unknown(); throw error }
              },
              async bind(binding) {
                try {
                  current(request)
                  if (!startUsed || !restorationVerified || retained.binding !== undefined || binding.request !== request
                    || binding.session.id !== request.childId || binding.child.session !== binding.session
                    || root.ctx.agents.get(request.childId) !== binding.child) throw new ManagedCommandJournalError()
                  retained.binding = binding
                  const completion = subagents.completionOf(binding)
                  void completion.then((receipt) => {
                    if (receipt !== completed || receipt.state !== 'joined') { unknown(); return }
                    try {
                      current(request, false)
                      if (childAck === undefined || binding.session.seq !== childAck.through.seq + 1
                        || binding.child.session !== binding.session) {
                        throw new ManagedCommandJournalError()
                      }
                      if (!command.settle(operationId, 'done')) throw new ManagedCommandJournalError()
                      const row = live.get(operationId)
                      if (row?.phase !== 'returned' || prefixSha256 === undefined) throw new ManagedCommandJournalError()
                      returned.set(request.childId, { binding, receipt, row, prefixSha256 })
                      requests.delete(request)
                    } catch { unknown() }
                  }, unknown)
                  const startSeq = SessionSeq(binding.session.seq)
                  record({ ...identity, phase: 'bound', startSeq })
                  await flush(); current(request); assertBinding()
                  if (binding.session.seq !== Number(startSeq)) throw new ManagedCommandJournalError()
                  await hooks?.bound(binding, operationId)
                  current(request); assertBinding()
                  if (binding.session.seq !== Number(startSeq)) throw new ManagedCommandJournalError()
                } catch (error) { unknown(); throw error }
              },
              async prepareReturn(r, _result, message) {
                try {
                  current(request, false)
                  if (r !== request || ticket !== undefined) throw new ManagedCommandJournalError()
                  const binding = assertBinding(), state = live.get(operationId)
                  if (state?.phase !== 'bound') throw new ManagedCommandJournalError()
                  await hooks?.beforeReturn(binding, operationId, message)
                  current(request, false); assertBinding()
                  const sequence = binding.session.seq, ack = await binding.writer.acknowledge()
                  current(request, false); assertBinding()
                  if (binding.session.seq !== sequence || ack.through.seq !== sequence - 1
                    || ack.liveFromSeq > state.startSeq || ack.through.seq < state.startSeq) throw new ManagedCommandJournalError()
                  const scan = binding.writer.recoveryEntries?.bind(binding.writer)
                  if (scan === undefined) throw new ManagedCommandJournalError()
                  const hash = createHash('sha256')
                  let rows = 0, bytes = 0
                  for await (const row of scan({ signal: request.signal })) {
                    current(request, false); rows++; bytes += row.byteLength
                    if (rows > MANAGED_COMMAND_LIMITS.records || bytes > MANAGED_COMMAND_LIMITS.encodedBytes) {
                      throw new ManagedCommandJournalError()
                    }
                    await exactRestoredRow(binding.session, row); hash.update(row)
                  }
                  current(request, false); assertBinding()
                  if (binding.session.seq !== sequence) throw new ManagedCommandJournalError()
                  prefixSha256 = hash.digest('hex')
                  childAck = ack
                  end = { ...identity, phase: 'child-ended', startSeq: state.startSeq, liveFromSeq: ack.liveFromSeq,
                    throughSeq: ack.through.seq, entrySha256: digest(binding.writer.encodedEntry(ack.through)) }
                  record(end)
                  await flush(); current(request, false); assertBinding()
                  binding.writer.encodedEntry(ack.through)
                  if (binding.session.seq !== sequence) throw new ManagedCommandJournalError()
                  ticket = Object.freeze({ request, message })
                  finalChecks.push(() => {
                    if (binding.child.session !== binding.session || binding.session.seq !== sequence) {
                      throw new ManagedCommandJournalError()
                    }
                  })
                  return ticket
                } catch (error) { unknown(); throw error }
              },
              async publishReturn(value, publish) {
                try {
                  current(request, false)
                  if (command.phase !== 'open') throw new ManagedCommandJournalError()
                  if (value !== ticket || ticket === undefined || publicationUsed || end === undefined) {
                    throw new ManagedCommandJournalError()
                  }
                  publicationUsed = true
                  const exactTicket = ticket
                  const detach = root.ctx.on('session/event', (observed, event) => {
                    if (observed === session && event.type === 'agent/inbox/spliced'
                      && event.data.inserted.some(message => message.id === exactTicket.message.id
                        && isDeepStrictEqual(message, exactTicket.message))) {
                      if (parentEvent !== undefined) duplicatePublication = true
                      else parentEvent = event
                    }
                  }, { global: true })
                  try { publish() } finally { detach() }
                  if (parentEvent === undefined || duplicatePublication) throw new ManagedCommandJournalError()
                  const ack = await view.acknowledge()
                  current(request, false); view.encodedEntry(ack.through)
                  if (ack.liveFromSeq > parentEvent.seq || ack.through.seq < parentEvent.seq) throw new ManagedCommandJournalError()
                  parentAck = ack; publicationJoined = true
                } catch (error) { unknown(); throw error }
              },
              async complete(receipt) {
                try {
                  current(request, false)
                  if (completed !== undefined || ticket === undefined || !publicationJoined || receipt.state !== 'joined' || receipt.request !== request
                    || receipt.returnTicket !== ticket || end === undefined || childAck === undefined || parentEvent === undefined
                    || parentAck === undefined || receipt.childAck?.through !== childAck.through
                    || receipt.childAck.liveFromSeq !== childAck.liveFromSeq || receipt.parentAck === undefined
                    || receipt.parentAck.liveFromSeq > parentEvent.seq || receipt.parentAck.through.seq < parentEvent.seq
                    || retained.binding?.session.seq !== end.throughSeq + 1) throw new ManagedCommandJournalError()
                  view.encodedEntry(receipt.parentAck.through)
                  record({ ...end, phase: 'returned', messageId: ticket.message.id,
                    parentEventSeq: parentEvent.seq, parentEntrySha256: digest(view.encodedEntry(parentEvent)) })
                  await flush(); current(request, false)
                  completed = receipt
                } catch (error) { unknown(); throw error }
              },
              async fail(receipt) { if (receipt.request !== request) throw new ManagedCommandJournalError(); unknown() },
            },
          }
        } catch (error) { unknown(); throw error }
      },
    }
  }
  return { status: 'ready', prior, journal, acknowledgePrefix, ...(options?.participants === undefined ? {} : { createChildAdmission }) }
}

/** Compare one scanned row to the exact normally restored immutable event. */
async function exactRestoredRow(session: Session, row: Uint8Array): Promise<SessionEvent> {
  const value: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(row))
  if (typeof value !== 'object' || value === null || !('seq' in value) || typeof value.seq !== 'number' || !Number.isSafeInteger(value.seq)) {
    throw new ManagedCommandJournalError()
  }
  const events = await session.readEvents(SessionLogOffset(value.seq), SessionLogOffset(value.seq + 1))
  const event = events[0]
  if (event === undefined || !isDeepStrictEqual(value, event)) throw new ManagedCommandJournalError()
  return event
}

/** Exhaust and join one exact normally restored child without starting or repairing it. */
async function verifyRestoredChild(
  participant: Returned, resolver: ChildParticipantResolver, account: (row: Uint8Array) => void,
  signal?: AbortSignal, expectedPrefix?: string,
): Promise<{ verify: () => Promise<void>; assertCurrent: () => void }> {
  Object.freeze(participant.ref)
  if (participant.version === 2) Object.freeze(participant.previous)
  Object.freeze(participant)
  const resolved = await resolver.resolve(participant)
  signal?.throwIfAborted()
  if (resolved === undefined || resolved.session.id !== participant.childSessionId) throw new ManagedCommandJournalError()
  const { session, persistence } = resolved, sequence = session.seq, view = persistence.durableLog(session)
  const restoredAt = participant.throughSeq + 1
  const liveFrom = session.firstLiveSeq
  // A sole empty end-seed may already be persisted; restoring it again appends no row.
  if (sequence !== restoredAt + 1 || session.firstLifecycleSeq !== liveFrom
    || (liveFrom !== restoredAt && liveFrom !== sequence)
    || view?.recoveryEntries === undefined) throw new ManagedCommandJournalError()
  const recoveryEntries = view.recoveryEntries.bind(view)
  let final: SessionEvent | undefined, initial = false, resume = false
  const scanHash = createHash('sha256'), prefixHash = createHash('sha256'), previousHash = createHash('sha256')
  const previous = participant.version === 2 ? participant.previous : undefined
  let previousInitial = false, previousEnd = false, previousResume = false
  for await (const row of recoveryEntries(signal === undefined ? undefined : { signal })) {
    signal?.throwIfAborted()
    account(row); scanHash.update(row)
    const event = await exactRestoredRow(session, row)
    if (event.seq <= participant.throughSeq) prefixHash.update(row)
    if (previous !== undefined) {
      if (event.seq <= previous.throughSeq) previousHash.update(row)
      if (event.seq >= previous.startSeq && event.seq <= previous.throughSeq && event.type === 'agent/inbox/spliced'
        && event.data.inserted.some(message => message.id === previous.initialMessageId)) previousInitial = true
      if (event.seq === previous.throughSeq) previousEnd = digest(row) === previous.entrySha256
      if (event.seq === previous.throughSeq + 1) {
        if (event.type !== 'session/end-seed' || !isDeepStrictEqual(event.data, {})) throw new ManagedCommandJournalError()
        previousResume = true
      }
    }
    if (event.seq >= participant.startSeq && event.seq <= participant.throughSeq && event.type === 'agent/inbox/spliced'
      && event.data.inserted.some(message => message.id === participant.initialMessageId)) initial = true
    if (event.seq === restoredAt) {
      if (event.type !== 'session/end-seed' || !isDeepStrictEqual(event.data, {})) throw new ManagedCommandJournalError()
      resume = true
    }
    if (event.seq === participant.throughSeq) {
      if (digest(row) !== participant.entrySha256) throw new ManagedCommandJournalError()
      final = event
    }
  }
  signal?.throwIfAborted()
  if (!initial || !resume || final === undefined || session.seq !== sequence
    || (expectedPrefix !== undefined && prefixHash.digest('hex') !== expectedPrefix)
    || (previous !== undefined && (!previousInitial || !previousEnd || !previousResume
      || previousHash.digest('hex') !== previous.prefixSha256))) throw new ManagedCommandJournalError()
  const end = final
  const recheck = (): void => { if (session.seq !== sequence) throw new ManagedCommandJournalError(); view.encodedEntry(end) }
  recheck()
  const expectedHash = scanHash.digest('hex')
  return { assertCurrent: recheck, verify: async () => {
    recheck()
    const finalHash = createHash('sha256')
    for await (const row of recoveryEntries(signal === undefined ? undefined : { signal })) {
      signal?.throwIfAborted(); account(row); finalHash.update(row)
    }
    signal?.throwIfAborted(); recheck()
    if (finalHash.digest('hex') !== expectedHash) throw new ManagedCommandJournalError()
  } }
}
