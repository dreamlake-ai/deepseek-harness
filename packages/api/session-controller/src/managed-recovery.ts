/** Exact data-only child restoration for the managed journal; never activates an Agent. */
import { symbols, type Context } from '@deepseek-ai/cordis'
import { isDeepStrictEqual } from 'node:util'
import type { ChildParticipantResolver } from '@deepseek-ai/dsh-managed-command'
import type { Session, SessionId } from '@deepseek-ai/dsh-session'
import type { SessionTitleHold } from '@deepseek-ai/dsh-session-title'
import type { SessionData } from '@deepseek-ai/dsh-session-data'
import { RemoteError } from '@deepseek-ai/dsh-typert-protocol'

type Participant = Parameters<ChildParticipantResolver['resolve']>[0]
type Resolved = Awaited<ReturnType<ChildParticipantResolver['resolve']>>
function identity(service: object | undefined): unknown {
  return service === undefined ? undefined : Reflect.get(service, symbols.original) ?? service
}
function unavailable(): never {
  throw new RemoteError('session/managed-unavailable', 'Child recovery identity is unavailable', {})
}
/** One attachment owns all restored child writers until its joined disposal. */
export class ManagedChildRecovery implements ChildParticipantResolver {
  private readonly rows = new Map<SessionId, {
    participant: Participant
    session: Session
    data: SessionData
    detach: () => void
    titleHold?: SessionTitleHold
  }>()
  private readonly pending = new Map<SessionId, { participant: Participant; work: Promise<Resolved> }>()
  private readonly services
  private closed = false
  /**
   * @param ctx - exact service/writer topology used by the root attachment.
   */
  constructor(private readonly ctx: Context) {
    this.services = { data: ctx.get('sessionData'), persistence: ctx.get('sessionPersistence'), sessions: ctx.get('sessions'), agents: ctx.get('agents'), title: ctx.get('sessionTitle') }
  }
  private current() {
    const s = this.services
    if (this.closed || !s.data || !s.persistence || !s.sessions || !s.agents
      || identity(this.ctx.get('sessionData')) !== identity(s.data)
      || identity(this.ctx.get('sessionPersistence')) !== identity(s.persistence)
      || identity(this.ctx.get('sessions')) !== identity(s.sessions)
      || identity(this.ctx.get('agents')) !== identity(s.agents)
      || identity(this.ctx.get('sessionTitle')) !== identity(s.title)) unavailable()
    return { data: s.data, persistence: s.persistence, sessions: s.sessions, agents: s.agents, title: s.title }
  }
  /**
   * @param participant - journal-validated returned child identity.
   * @returns exact normal restoration, or refuses foreign/live ownership.
   */
  async resolve(participant: Participant): Promise<Resolved> {
    const services = this.current()
    const prior = this.rows.get(participant.childSessionId)
    if (prior) {
      if (!isDeepStrictEqual(participant, prior.participant) || services.agents.get(prior.session.id)
        || services.sessions.get(prior.session.id) !== prior.session
        || !services.persistence.durableLog(prior.session)) unavailable()
      return { session: prior.session, persistence: services.persistence }
    }
    const pending = this.pending.get(participant.childSessionId)
    if (pending) {
      if (!isDeepStrictEqual(participant, pending.participant)) unavailable()
      await pending.work
      this.current()
      // Reuse the same cached-path writer/Agent checks after the shared await.
      return this.resolve(participant)
    }
    const saved = structuredClone(participant)
    Object.freeze(saved.ref)
    if (saved.version === 2) Object.freeze(saved.previous)
    Object.freeze(saved)
    const work = this.restore(saved)
    this.pending.set(saved.childSessionId, { participant: saved, work })
    try { return await work } finally { this.pending.delete(saved.childSessionId) }
  }
  private async restore(participant: Participant): Promise<Resolved> {
    const { data: service, persistence, sessions, agents, title } = this.current()
    const id = participant.childSessionId
    if (agents.get(id) || sessions.get(id)) unavailable()
    const data = await service.open(id, { mode: 'write' })
    let detach: (() => void) | undefined
    try {
      this.current()
      if (agents.get(id) || sessions.get(id)) unavailable()
      const session = sessions.prepare(data, { mode: 'restore' })
      await data.flush()
      this.current()
      if (agents.get(id) || sessions.get(id)) unavailable()
      detach = sessions.enter(session); sessions.announce(session)
      this.current()
      const titleHold = title?.hold(session)
      await titleHold?.ready
      this.current()
      const flushed = await sessions.flush(session)
      this.current()
      if (!flushed || agents.get(id) || sessions.get(id) !== session || !persistence.durableLog(session)) unavailable()
      this.rows.set(id, { participant, session, data, detach, ...(titleHold ? { titleHold } : {}) })
      return { session, persistence }
    } catch (error: unknown) {
      const errors = [error]
      try { detach?.() } catch (cleanup: unknown) { errors.push(cleanup) }
      try { await data.close() } catch (cleanup: unknown) { errors.push(cleanup) }
      if (errors.length > 1) throw new AggregateError(errors, 'Child restoration cleanup remains uncertain')
      throw error
    }
  }
  /**
   * Join all restorations before attempting every owned detach and data close.
   * @returns after all owned cleanup settles.
   */
  async dispose(): Promise<void> {
    this.closed = true
    const errors: unknown[] = []
    const pending = await Promise.allSettled([...this.pending.values()].map(row => row.work))
    for (const result of pending) if (result.status === 'rejected') errors.push(result.reason)
    const rows = [...this.rows.values()].reverse()
    for (const row of rows) {
      try { row.detach() } catch (error: unknown) { errors.push(error) }
      try { await row.data.close() } catch (error: unknown) { errors.push(error) }
    }
    if (errors.length) throw new AggregateError(errors, 'Child recovery cleanup remains uncertain')
    if (identity(this.ctx.get('sessionTitle')) !== identity(this.services.title)) throw new Error('Child title service changed during cleanup')
    for (const row of rows) {
      try { await row.titleHold?.release() } catch (error: unknown) { errors.push(error) }
    }
    if (errors.length) throw new AggregateError(errors, 'Child title cleanup remains uncertain')
    this.rows.clear()
  }
}
