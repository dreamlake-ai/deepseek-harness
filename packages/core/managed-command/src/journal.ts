/**
 * Root-only managed records on a restored Session's existing durable writer.
 * Normal full restoration and announcement must precede this adapter; it does
 * not launch an Agent or authorize untracked producers.
 * @module
 */
import { TextDecoder } from 'node:util'
import { HarnessError } from '@deepseek-ai/dsh-error'
import { SessionSeq } from '@deepseek-ai/dsh-session'
import type { Session, SessionEvent, SessionId } from '@deepseek-ai/dsh-session'
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence'
import { prepareSessionAppend } from '@deepseek-ai/dsh-session-store'
import type { PreparedSessionAppend } from '@deepseek-ai/dsh-session-store'
import { createEncodedPriorCommandRecovery, parseManagedCommandRecord } from './index.ts'
import type { CommandJournal, ManagedCommandRecord, SessionCommandJournalRecovery } from './types.ts'

/** A root journal cannot establish its required owning-writer preconditions. */
export class ManagedCommandJournalError extends HarnessError {
  constructor() {
    super('Managed-command root journal is unavailable or no longer current', 'MANAGED_COMMAND_JOURNAL')
  }
}

/** Reject child participation until all participating writers can acknowledge. */
function assertRoot(record: ManagedCommandRecord, root: SessionId): void {
  if (record.op === 'admitted') {
    if (record.cause.kind === 'tool' && record.cause.sessionId !== root) throw new ManagedCommandJournalError()
    const subject = record.subject
    if (subject.kind === 'activation' || ((subject.kind === 'job' || subject.kind === 'delivery') && subject.sessionId !== root)) {
      throw new ManagedCommandJournalError()
    }
  } else if ((record.op === 'turn-started' || record.op === 'turn-ended') && record.sessionId !== root) {
    throw new ManagedCommandJournalError()
  } else if (record.op === 'cut' && record.turns.some(turn => turn.sessionId !== root)) {
    throw new ManagedCommandJournalError()
  }
}

/**
 * Recover the exact root's prior command before exposing its append port.
 * Normal persisted-data and SessionStore restoration, materialization and
 * announcement are caller prerequisites. No running Agent may admit work while
 * this read is pending. An unresolved prefix returns no journal; it never heals
 * by scanning later records. JSONL bounds every raw row before this adapter
 * decodes it, and successful completion includes current-artifact validation.
 * @param session - exact restored and announced root Session object.
 * @param persistence - its owning persistence service, with recoveryEntries support.
 * @param options - optional cancellation of recovery and later journal operations.
 * @returns a stable prior state and root-only journal, or unresolved prior without a journal.
 * @throws when the owning writer, bounded reader or required history refuses.
 */
export async function createSessionCommandJournal(
  session: Session,
  persistence: SessionPersistence,
  options?: { readonly signal?: AbortSignal },
): Promise<SessionCommandJournalRecovery> {
  const signal = options?.signal
  signal?.throwIfAborted()
  const view = persistence.durableLog(session)
  if (view?.recoveryEntries === undefined) throw new ManagedCommandJournalError()
  const sequence = session.seq
  const recovery = createEncodedPriorCommandRecovery()
  const decoder = new TextDecoder('utf-8', { fatal: true })
  for await (const row of view.recoveryEntries(options)) {
    signal?.throwIfAborted()
    let value: unknown
    try { value = JSON.parse(decoder.decode(row)) } catch { throw new ManagedCommandJournalError() }
    if (typeof value !== 'object' || value === null || !('type' in value)) throw new ManagedCommandJournalError()
    if (value.type !== 'managed-command/record') continue
    const { done } = recovery.acceptEntry(row)
    if (!('data' in value)) throw new ManagedCommandJournalError()
    assertRoot(parseManagedCommandRecord(value.data), session.id)
    if (done) break
  }
  signal?.throwIfAborted()
  const prior = recovery.finish()
  if (prior.state === 'unresolved') return { status: 'unresolved', prior }
  if (session.seq !== sequence || persistence.durableLog(session) === undefined) throw new ManagedCommandJournalError()

  let pending: { record: ManagedCommandRecord; candidate: PreparedSessionAppend<'managed-command/record'> } | undefined
  let last: SessionEvent<'managed-command/record'> | undefined
  const journal: CommandJournal = {
    encodedBytes(record) {
      signal?.throwIfAborted()
      if (pending !== undefined) { pending = undefined; throw new ManagedCommandJournalError() }
      assertRoot(record, session.id)
      const candidate = prepareSessionAppend(session, 'managed-command/record', record)
      const encoded = view.encodedEntry(candidate.event)
      pending = { record, candidate }
      return encoded.byteLength
    },
    append(record) {
      const prepared = pending
      pending = undefined
      signal?.throwIfAborted()
      if (prepared === undefined || prepared.record !== record) throw new ManagedCommandJournalError()
      // This nonmutating call rechecks the original writer immediately before
      // the prepared commit's own sequence and attachment checks.
      view.encodedEntry(prepared.candidate.event)
      last = prepared.candidate.commit()
      return last.seq
    },
    position() {
      signal?.throwIfAborted()
      if (session.seq === 0) throw new ManagedCommandJournalError()
      return SessionSeq(session.seq - 1)
    },
    async flush() {
      signal?.throwIfAborted()
      if (pending !== undefined) throw new ManagedCommandJournalError()
      const end = session.seq
      const exact = last?.seq === end - 1 ? last : undefined
      const ack = await view.acknowledge()
      signal?.throwIfAborted()
      // encodedEntry revalidates the same captured writer after the await;
      // a replacement writer for the same ID cannot make the old view current.
      view.encodedEntry(ack.through)
      return session.seq === end && ack.through.seq === end - 1
        && (exact === undefined || ack.through === exact)
    },
  }
  return { status: 'ready', prior, journal }
}
