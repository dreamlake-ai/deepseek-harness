import { describe, expect, it, vi, afterEach } from 'vitest'
import { brandString } from '@deepseek-ai/dsh-brand'
import type { SessionEvent, SessionId } from '@deepseek-ai/dsh-session'
import { SessionStore } from '../src/index.ts'
import { memoryContext } from './context.ts'
import { fixtureLive, fixturePrepared, fixtureSession } from './fixtures.ts'

afterEach(() => vi.restoreAllMocks())

describe('prepared Session append', () => {
  it('commits the exact frozen envelope and preparation time once through ordinary publication', async () => {
    const ctx = await memoryContext()
    const session = await fixtureLive(ctx, brandString<SessionId>('prepared-exact'))
    const observed: SessionEvent[] = []
    ctx.on('session/event', (source, event) => { if (source === session) observed.push(event) })
    const clock = vi.spyOn(Date, 'now').mockReturnValue(123)
    const data = { turn: 1 }
    const candidate = SessionStore.prepareAppend(session, 'turn/start', data)
    const encoded = JSON.stringify(candidate.event)
    data.turn = 99
    clock.mockReturnValue(456)
    expect(session.seq).toBe(0)
    expect(observed).toEqual([])
    expect(Object.isFrozen(candidate.event)).toBe(true)
    expect(Object.isFrozen(candidate.event.data)).toBe(true)
    expect(candidate.commit()).toBe(candidate.event)
    expect(observed).toEqual([candidate.event])
    expect(observed[0]).toBe(candidate.event)
    expect(JSON.stringify(observed[0])).toBe(encoded)
    expect(candidate.event.time).toBe(123)
    expect(candidate.event.data).toEqual({ turn: 1 })
    expect(() => candidate.commit()).toThrow(expect.objectContaining({ code: 'SESSION_PREPARED_APPEND_CONFLICT', message: expect.stringContaining('already consumed') }))
    expect(session.seq).toBe(1)
  })

  it('refuses a stale sequence without renumbering or publication, and consumes the refusal', async () => {
    const ctx = await memoryContext()
    const session = await fixtureLive(ctx, brandString<SessionId>('prepared-stale'))
    const candidate = SessionStore.prepareAppend(session, 'turn/start', { turn: 1 })
    session.append('turn/start', { turn: 2 })
    expect(() => candidate.commit()).toThrow(/stale/)
    expect(() => candidate.commit()).toThrow(expect.objectContaining({ code: 'SESSION_PREPARED_APPEND_CONFLICT', message: expect.stringContaining('already consumed') }))
    expect(session.seq).toBe(1)
    expect(candidate.event.seq).toBe(0)
  })

  it('refuses changed attachment even when the sequence did not advance', async () => {
    const ctx = await memoryContext()
    const session = await fixturePrepared(ctx, brandString<SessionId>('prepared-detach'))
    const detach = ctx.sessions.enter(session)
    ctx.sessions.announce(session)
    const candidate = SessionStore.prepareAppend(session, 'turn/start', { turn: 1 })
    detach()
    expect(() => candidate.commit()).toThrow(/outside a SessionStore|attachment changed/)
    expect(session.seq).toBe(0)
  })

  it('refuses attaching a previously detached candidate to a store', async () => {
    const ctx = await memoryContext()
    const session = await fixtureSession(ctx, brandString<SessionId>('prepared-attach'))
    const candidate = SessionStore.prepareAppend(session, 'turn/start', { turn: 1 })
    ctx.sessions.enter(session)
    ctx.sessions.announce(session)
    expect(() => candidate.commit()).toThrow(/attachment changed/)
    expect(session.seq).toBe(0)
  })

  it('refuses preparation during event publication without nested effects', async () => {
    const ctx = await memoryContext()
    const session = await fixtureLive(ctx, brandString<SessionId>('prepared-reentry'))
    let refused = false
    ctx.on('session/event', (source) => {
      if (source !== session) return
      expect(() => SessionStore.prepareAppend(session, 'turn/start', { turn: 2 })).toThrow(/reenter/)
      refused = true
    })
    session.append('turn/start', { turn: 1 })
    expect(refused).toBe(true)
    expect(session.seq).toBe(1)
  })
})
