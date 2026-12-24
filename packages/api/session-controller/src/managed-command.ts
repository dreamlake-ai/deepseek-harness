/** Connection-owned orchestration over the managed Agent's existing ledger. */
import { randomUUID } from 'node:crypto'
import { symbols, type Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { attachManagedAgentRoot, parsePermitAnswer, parseStopCommandRequest } from '@deepseek-ai/dsh-managed-command'
import type { CommandRef, CommandResult, ManagedAgentHandle } from '@deepseek-ai/dsh-managed-command'
import type { SessionTitleHold } from '@deepseek-ai/dsh-session-title'
import type { UserMessage, SessionId } from '@deepseek-ai/dsh-session'
import { RemoteError } from '@deepseek-ai/dsh-typert-protocol'
import type { PeerScope, RemoteInvocation } from '@deepseek-ai/dsh-typert-protocol'
import type { SessionCommandAddress, SessionCommandFrame, SessionCommandOpenValue, SessionCommandPermitRequest, SessionCommandStatus, SessionCommandStopRequest, SessionCommandStopValue } from './types.ts'
import { ManagedChildRecovery } from './managed-recovery.ts'

function identity(service: object | undefined): unknown {
  return service === undefined ? undefined : Reflect.get(service, symbols.original) ?? service
}
interface Reservation {
  readonly context: Context
  readonly persistence: unknown
  readonly agents: unknown
  readonly sessions: unknown
  readonly title: unknown
  titleHold?: SessionTitleHold | undefined
  readonly address: SessionCommandAddress
  readonly peer: PeerScope
  readonly signal: AbortSignal
  readonly queue: { frame: SessionCommandFrame; bytes: number }[]
  readonly pending: Set<Promise<unknown>>
  readonly permits: Map<string, string>
  permitBytes: number
  readonly recovery: ManagedChildRecovery
  wake: () => void
  bytes: number
  closing: boolean
  closed: boolean
  opening: boolean
  openWork?: Promise<SessionCommandOpenValue>
  cleanup?: Promise<void>
  failed: boolean
  cleanupCall: boolean
  releaseOwned?: () => Promise<void>
  handle?: ManagedAgentHandle
  result?: CommandResult
}
const clock = {
  wallNow: Date.now,
  monotonicNow: () => performance.now(),
  schedule(ms: number, callback: () => void) { const timer = setTimeout(callback, ms); return () => { clearTimeout(timer) } },
}
function equal(a: CommandRef, b: CommandRef): boolean {
  return a.commandId === b.commandId && a.requestId === b.requestId
    && a.attemptId === b.attemptId && a.launchId === b.launchId
}
function checked(address: SessionCommandAddress): SessionCommandAddress {
  const { ref } = parseStopCommandRequest({ ref: address.ref, stopId: 'validation', cause: 'user-cancel' })
  return Object.freeze({ sessionId: address.sessionId, ref })
}
function isOwner(invocation: RemoteInvocation): boolean {
  // Remote PrincipalMap is extended by deployment policy plugins outside the Host compiler face.
  // oxlint-disable-next-line typescript/no-unnecessary-condition
  return invocation.peer.principal.kind === 'owner'
}
/** Require actual current invocation authority, never an absent-call owner default. */
function owner(invocation: RemoteInvocation | undefined): RemoteInvocation {
  if (!invocation || invocation.signal.aborted || invocation.peer.signal.aborted || !isOwner(invocation)) {
    throw new RemoteError('session/managed-authority', 'A current owner connection is required', {})
  }
  return invocation
}

/** One controller instance owns reservations and joins their effects on unload. */
export class ManagedSessionCommands {
  private readonly reservations = new Map<SessionId, Reservation>()
  private disposed = false
  /**
   * @param ctx - owning controller service context.
   */
  constructor(ctx: Context, private readonly persistenceContext: () => Context | undefined) {
    ctx.effect(() => async () => {
      this.disposed = true
      const outcomes = await Promise.allSettled([...this.reservations.values()].map(row => this.close(row)))
      const errors = outcomes.filter(outcome => outcome.status === 'rejected').map((outcome): unknown => outcome.reason)
      if (errors.length) throw new AggregateError(errors, 'Managed controller cleanup remains uncertain')
    }, 'sessionController.managedCommands')
  }

  /**
   * Refuse ordinary input/activation before it can bypass a managed reservation.
   * @param sessionId - exact root.
   */
  assertOrdinary(sessionId: SessionId): void {
    const prior = this.reservations.get(sessionId)
    if (prior && !(prior.closed && prior.result?.state === 'cut' && !prior.failed)) throw new RemoteError('session/managed-unavailable', 'The Session is reserved for managed execution', {})
  }

  /**
   * Reserve a root on an authenticated connection before any input admission.
   * @param invocation - actual Gateway call.
   * @param address - exact root and command identity.
   * @param signal - stream cancellation.
   * @returns bounded permit/result frames; finalization joins owned work.
   */
  async *observe(
    invocation: RemoteInvocation | undefined, address: SessionCommandAddress, signal: AbortSignal,
  ): AsyncGenerator<SessionCommandFrame> {
    const peer = owner(invocation).peer, saved = checked(address)
    signal.throwIfAborted()
    const context = this.persistenceContext()
    const persistence = context?.get('sessionPersistence')
    if (!context || !persistence) throw new RemoteError('session/managed-unavailable', 'Managed persistence is unavailable', {})
    const previous = this.reservations.get(saved.sessionId)
    if (this.disposed || (previous && !(previous.closed && previous.result?.state === 'cut' && !previous.failed))) {
      throw new RemoteError('session/managed-unavailable', 'Managed reservation is unavailable', {})
    }
    const row: Reservation = { context, persistence: identity(persistence),
      agents: identity(context.get('agents')), sessions: identity(context.get('sessions')), title: identity(context.get('sessionTitle')), address: saved, peer, signal,
      queue: [], pending: new Set(), permits: new Map(), permitBytes: 0, wake() {}, bytes: 0,
      closing: false, closed: false, opening: false, failed: false, cleanupCall: false, recovery: new ManagedChildRecovery(context) }
    this.reservations.set(saved.sessionId, row)
    const abort = () => { row.closing = true; row.wake(); void this.close(row).catch(() => { row.failed = true }) }
    signal.addEventListener('abort', abort, { once: true }); peer.signal.addEventListener('abort', abort, { once: true })
    try {
      this.current(row)
      yield { kind: 'ready', ...saved }
      while (!row.closing) {
        const item = row.queue.shift()
        if (item) {
          row.bytes -= item.bytes
          yield item.frame
        } else if (row.result) {
          yield { kind: 'result', ...row.address, result: row.result }
          return
        } else {
          const wait = Promise.withResolvers<void>(); row.wake = wait.resolve
          // Setting the wake callback is synchronous; revocation/result callbacks run after this await.
          await wait.promise
        }
      }
    } finally {
      row.closing = true; row.wake()
      signal.removeEventListener('abort', abort); peer.signal.removeEventListener('abort', abort)
      await this.close(row)
    }
  }

  /**
   * Attach the real ledger and admit the already validated immutable input once.
   * @param invocation - owning connection's live call.
   * @param address - exact reservation.
   * @param deadlineAt - existing ledger deadline.
   * @param prepare - tracked intake; must not launch model or tool work.
   * @returns existing open refusal or actual message identity.
   */
  async open(invocation: RemoteInvocation | undefined, address: SessionCommandAddress, deadlineAt: number,
    prepare: (assertCurrent: () => void) => Promise<{
      agent: Agent
      message: UserMessage
      commit: () => void
      dispose: () => void
      ready?: () => void
      releaseOwned?: () => Promise<void>
    }>,
  ): Promise<SessionCommandOpenValue> {
    const call = owner(invocation), row = this.owned(call, address)
    if (row.opening) return { opened: false, code: 'busy' }
    if (row.handle) return { opened: false, code: 'duplicate-request' }
    if (!Number.isSafeInteger(deadlineAt) || deadlineAt <= Date.now()) return { opened: false, code: 'deadline-exceeded' }
    row.opening = true
    const operation = (async (): Promise<SessionCommandOpenValue> => {
      let intake: Awaited<ReturnType<typeof prepare>> | undefined
      try {
        this.current(row); call.signal.throwIfAborted()
        intake = await prepare(() => { this.current(row); call.signal.throwIfAborted() })
        if (intake.releaseOwned) row.releaseOwned = intake.releaseOwned
        this.current(row); call.signal.throwIfAborted()
        const agent = intake.agent, session = agent.session
        if (row.context.agents.get(agent.id) !== agent || row.context.sessions.get(session.id) !== session) {
          throw new RemoteError('session/managed-unavailable', 'Managed root writer changed', {})
        }
        row.titleHold = row.context.get('sessionTitle')?.hold(session)
        await row.titleHold?.ready
        this.current(row); call.signal.throwIfAborted()
        if (row.context.agents.get(agent.id) !== agent || row.context.sessions.get(session.id) !== session) {
          throw new RemoteError('session/managed-unavailable', 'Managed root writer changed during title drain', {})
        }
        const flushed = await row.context.sessions.flush(session)
        this.current(row); call.signal.throwIfAborted()
        if (!flushed || row.context.agents.get(agent.id) !== agent || row.context.sessions.get(session.id) !== session) {
          throw new RemoteError('session/managed-unavailable', 'Managed root durability is unavailable', {})
        }
        const children = row.context.get('subagents')
        row.handle = await attachManagedAgentRoot(row.context, intake.agent, {
          clock, authority: { publish: (request) => { this.current(row); this.enqueue(row, { kind: 'permit', sessionId: address.sessionId, request }) } },
          assertCurrent: () => { this.current(row) },
          ...(children ? { children: { runtime: children, participants: row.recovery } } : {}),
        })
        this.current(row); call.signal.throwIfAborted()
        intake.ready?.()
        const opened = await row.handle.open({ ref: row.address.ref, deadlineAt, messageId: intake.message.id }, intake.message)
        if (!opened.opened) return opened
        intake.commit()
        void this.track(row, opened.command.result.then((result) => {
          row.result = result
          row.wake()
        }, (_error: unknown) => { row.failed = true; row.result = { state: 'unresolved', code: 'operation-lost' }; row.closing = true; row.wake() }))
        return { opened: true, ref: row.address.ref, messageId: intake.message.id }
      } catch (error: unknown) {
        row.failed = true; row.closing = true; row.wake()
        throw error
      } finally { intake?.dispose(); row.opening = false }
    })()
    row.openWork = operation
    return this.track(row, operation)
  }

  /**
   * Answer an offered permit through its exact owner peer.
   * @param invocation - current exact owner peer.
   * @param request - exact permit identity.
   * @returns whether the ledger accepted it.
   */
  permit(invocation: RemoteInvocation | undefined, request: SessionCommandPermitRequest): { accepted: boolean } {
    const answer = parsePermitAnswer(request.answer)
    const row = this.owned(invocation, { sessionId: request.sessionId, ref: answer.ref })
    const accepted = row.handle?.answerPermit(answer) ?? false
    if (accepted) {
      const encoded = row.permits.get(answer.permitId)
      if (encoded !== undefined) { row.permitBytes -= Buffer.byteLength(encoded); row.permits.delete(answer.permitId) }
    }
    return { accepted }
  }

  /**
   * Stop the exact retained command and join its owned work.
   * @param invocation - current owner; cleanup may come from a replacement connection.
   * @param request - exact stop identity.
   * @returns joined ledger stop state.
   */
  async stop(invocation: RemoteInvocation | undefined, request: SessionCommandStopRequest): Promise<SessionCommandStopValue> {
    owner(invocation)
    const stop = parseStopCommandRequest(request.request), row = this.reservations.get(request.sessionId)
    if (!row || !equal(row.address.ref, stop.ref) || !row.handle) return { state: 'wrong-command' }
    return this.track(row, row.handle.stop(stop))
  }

  /**
   * Read retained command status without activating its Agent.
   * @param invocation - current owner.
   * @param address - observed identity.
   * @returns retained status without Agent activation or writer acquisition.
   */
  status(invocation: RemoteInvocation | undefined, address: SessionCommandAddress): SessionCommandStatus {
    owner(invocation); const saved = checked(address), row = this.reservations.get(saved.sessionId)
    if (!row || !equal(row.address.ref, saved.ref)) return { state: 'unknown', sessionId: saved.sessionId, reason: 'not-retained' }
    if (row.failed) return { state: 'unknown', sessionId: saved.sessionId, reason: 'unavailable' }
    if (row.result) return { state: 'result', ...saved, result: row.result }
    if (row.closing) return { state: 'unknown', sessionId: saved.sessionId, reason: 'unavailable' }
    const observed = row.handle?.observe()
    if (observed?.phase) return { state: 'live', ...saved, phase: observed.phase, poisoned: observed.poisoned || row.failed }
    return { state: 'unknown', sessionId: saved.sessionId, reason: 'unavailable' }
  }

  /**
   * Revoke and join every reservation belonging to an unloaded dependency scope.
   * @param context - exact child context being unloaded.
   * @returns after all owned cleanup has settled.
   */
  async closeContext(context: Context): Promise<void> {
    const rows = [...this.reservations.values()].filter(row => row.context === context)
    for (const row of rows) { row.closing = true; row.wake() }
    const outcomes = await Promise.allSettled(rows.map(row => this.close(row)))
    const errors: unknown[] = outcomes.filter(outcome => outcome.status === 'rejected').map((outcome): unknown => outcome.reason)
    if (errors.length) throw new AggregateError(errors, 'Managed persistence cleanup remains uncertain')
  }
  private owned(invocation: RemoteInvocation | undefined, address: SessionCommandAddress): Reservation {
    const peer = owner(invocation).peer, row = this.reservations.get(address.sessionId)
    if (!row || peer !== row.peer || !equal(checked(address).ref, row.address.ref)) throw new RemoteError('session/managed-authority', 'Managed connection or command identity changed', {})
    this.current(row); return row
  }
  private current(row: Reservation): void {
    // Only the synchronous entry into exact lease-lost stop may run after connection loss.
    if (row.cleanupCall) return
    if (this.disposed || row.closing || row.closed || row.failed || row.peer.signal.aborted || row.signal.aborted
      || this.reservations.get(row.address.sessionId) !== row || this.persistenceContext() !== row.context
      || identity(row.context.get('sessionPersistence')) !== row.persistence
      || identity(row.context.get('agents')) !== row.agents || identity(row.context.get('sessions')) !== row.sessions
      || identity(row.context.get('sessionTitle')) !== row.title) {
      throw new RemoteError('session/managed-unavailable', 'Managed authority is no longer current', {})
    }
  }
  private enqueue(row: Reservation, frame: SessionCommandFrame): void {
    const encoded = JSON.stringify(frame), bytes = Buffer.byteLength(encoded)
    if (frame.kind !== 'permit') throw new Error('Only permit frames enter the bounded queue')
    const previous = row.permits.get(frame.request.permitId)
    if (previous === encoded) return
    if (previous !== undefined || row.permits.size >= 64 || row.permitBytes + bytes > 65536
      || row.queue.length >= 64 || row.bytes + bytes > 65536) {
      row.failed = true; row.closing = true; row.wake()
      throw new RemoteError('session/managed-unavailable', 'Managed control stream capacity exceeded', {})
    }
    row.permits.set(frame.request.permitId, encoded); row.permitBytes += bytes
    row.queue.push({ frame, bytes }); row.bytes += bytes; row.wake()
  }
  private track<T>(row: Reservation, pending: Promise<T>): Promise<T> {
    row.pending.add(pending)
    void pending.then(() => { row.pending.delete(pending) }, () => { row.pending.delete(pending) })
    return pending
  }
  private close(row: Reservation): Promise<void> {
    return row.cleanup ??= this.cleanup(row)
  }
  private async cleanup(row: Reservation): Promise<void> {
    row.closing = true; row.wake()
    // Opening and intake must settle before disposal can observe their acquired handle.
    if (row.openWork) await Promise.allSettled([row.openWork])
    const errors: unknown[] = []
    if (row.handle && row.result?.state !== 'cut') {
      try {
        let stopped: Promise<SessionCommandStopValue>
        row.cleanupCall = true
        try { stopped = row.handle.stop(parseStopCommandRequest({ ref: row.address.ref, stopId: randomUUID(), cause: 'lease-lost' })) }
        finally { row.cleanupCall = false }
        await stopped
      } catch (error: unknown) { errors.push(error) }
    }
    try { await row.handle?.dispose() } catch (error: unknown) { errors.push(error) }
    await Promise.allSettled([...row.pending])
    try { await row.recovery.dispose() } catch (error: unknown) { errors.push(error) }
    try { await row.releaseOwned?.() } catch (error: unknown) { errors.push(error) }
    if (identity(row.context.get('sessionTitle')) !== row.title) errors.push(new Error('Managed title service changed during cleanup'))
    if (!errors.length && !row.failed) {
      try { await row.titleHold?.release() } catch (error: unknown) { errors.push(error) }
    }
    if (errors.length) {
      row.failed = true
      throw new AggregateError(errors, 'Managed command cleanup remains uncertain')
    }
    row.closed = true; row.queue.length = 0; row.bytes = 0; row.permits.clear(); row.permitBytes = 0
    if (!row.openWork && this.reservations.get(row.address.sessionId) === row) this.reservations.delete(row.address.sessionId)
    // Retain terminal/uncertain evidence. A subsequent observer may release only a known cut.
  }
}
