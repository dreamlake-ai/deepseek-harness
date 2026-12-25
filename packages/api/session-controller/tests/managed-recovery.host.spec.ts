/** Real data-only child restores; cached identity never grants live adoption. */
import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import { parseManagedCommandParticipant } from '@deepseek-ai/dsh-managed-command'
import { brandString } from '@deepseek-ai/dsh-brand'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import SessionTitleService from '@deepseek-ai/dsh-session-title'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, it, onTestFinished, vi, afterEach } from 'vitest'
import { ManagedChildRecovery } from '../src/managed-recovery.ts'

afterEach(() => { vi.restoreAllMocks() })

async function fixture(titles = false) {
  const dir = await mkdtemp(join(tmpdir(), 'dsh-child-recovery-')), ctx = new Context()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root: dir, compression: 'none' }); await ctx.plugin(AgentLoop)
  if (titles) await ctx.plugin(SessionTitleService, { fallbackMaxWords: 5, fallbackMaxBytes: 24, maxTitleBytes: 64 })
  const recovery = new ManagedChildRecovery(ctx)
  onTestFinished(async () => {
    await recovery.dispose().catch(() => {}); await ctx.fiber.dispose(); await rm(dir, { recursive: true, force: true })
  })
  async function participant(id: string) {
    const sessionId = brandString<SessionId>(id)
    const log = await ctx.sessionPersistence.create(buildSessionHeader(sessionId))
    await log.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } }, { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } }]); await log.close()
    const p = parseManagedCommandParticipant({ version: 1, ref: { version: 1, commandId: 'c', requestId: 'r', attemptId: 'a', launchId: 'l' }, operationId: 'op', phase: 'returned',
      runId: 'run', rootSessionId: 'root', parentSessionId: 'root', childSessionId: id, initialMessageId: 'initial', callId: 'call', rootCallId: 'call',
      startSeq: 0, liveFromSeq: 0, throughSeq: 1, entrySha256: 'a'.repeat(64), messageId: 'returned', parentEventSeq: 9, parentEntrySha256: 'b'.repeat(64) })
    if (p.phase !== 'returned') throw new Error('fixture')
    return p
  }
  return { ctx, recovery, participant }
}

it('restores data once, preserves exact cached participant, and never activates a child Agent', async () => {
  const f = await fixture(), p = await f.participant('child')
  const resume = vi.spyOn(f.ctx.agents, 'resume'), open = vi.spyOn(f.ctx.sessionData, 'open')
  const first = await f.recovery.resolve(p)
  expect(first?.session.seq).toBe(3)
  expect(await f.recovery.resolve(structuredClone(p))).toEqual(first)
  await expect(f.recovery.resolve({ ...p, runId: brandString<typeof p.runId>('foreign') })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  expect(open).toHaveBeenCalledTimes(1); expect(resume).not.toHaveBeenCalled()
  await f.recovery.dispose(); expect(f.ctx.sessions.get(p.childSessionId)).toBeUndefined()
})

it('refuses a conflicting participant while the original writer acquisition is pending', async () => {
  const f = await fixture(), p = await f.participant('pending')
  const original = f.ctx.sessionData.open.bind(f.ctx.sessionData)
  const gate = Promise.withResolvers<undefined>()
  const spy = vi.spyOn(f.ctx.sessionData, 'open').mockImplementation(async (...args) => { await gate.promise; return original(...args) })
  const work = f.recovery.resolve(p)
  await expect(f.recovery.resolve({ ...p, parentEntrySha256: 'c'.repeat(64) })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  gate.resolve(undefined); await work; expect(spy).toHaveBeenCalledTimes(1)
})

it('refuses replacement persistence after a successful cached restore', async () => {
  const f = await fixture(), p = await f.participant('cached'); await f.recovery.resolve(p)
  const foreign = new Context(); onTestFinished(() => foreign.fiber.dispose())
  const foreignDir = await mkdtemp(join(tmpdir(), 'dsh-foreign-child-')); onTestFinished(() => rm(foreignDir, { recursive: true, force: true }))
  await foreign.plugin(Jsonl, { root: foreignDir, compression: 'none' })
  const get = f.ctx.get.bind(f.ctx)
  vi.spyOn(f.ctx, 'get').mockImplementation((name): unknown => name === 'sessionPersistence' ? foreign.sessionPersistence : get(name))
  await expect(f.recovery.resolve(p)).rejects.toMatchObject({ code: 'session/managed-unavailable' })
})

it('attempts and joins every child close when one owned close rejects', async () => {
  const f = await fixture(), a = await f.participant('a'), b = await f.participant('b')
  const original = f.ctx.sessionData.open.bind(f.ctx.sessionData), closes: string[] = []
  vi.spyOn(f.ctx.sessionData, 'open').mockImplementation(async (...args) => {
    const data = await original(args[0], { mode: 'write' }), close = data.close.bind(data)
    vi.spyOn(data, 'close').mockImplementation(async () => { await close(); closes.push(String(args[0])); if (args[0] === b.childSessionId) throw new Error('injected close failure') })
    return data
  })
  await f.recovery.resolve(a); await f.recovery.resolve(b)
  await expect(f.recovery.dispose()).rejects.toThrow('cleanup remains uncertain')
  expect(closes).toEqual(['b', 'a'])
  expect(f.ctx.sessions.get(a.childSessionId)).toBeUndefined(); expect(f.ctx.sessions.get(b.childSessionId)).toBeUndefined()
})

it('joins an announced child flush and closes its writer when persistence changes before return', async () => {
  const f = await fixture(), p = await f.participant('held-flush')
  const entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  const original = f.ctx.sessions.flush.bind(f.ctx.sessions)
  vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (...args) => {
    entered.resolve(undefined); await release.promise; return original(...args)
  })
  onTestFinished(() => { release.resolve(undefined) })
  const resolving = f.recovery.resolve(p)
  const refused = expect(resolving).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await entered.promise
  expect(f.ctx.sessions.get(p.childSessionId)).toBeDefined()
  const get = f.ctx.get.bind(f.ctx)
  const lookup = vi.spyOn(f.ctx, 'get').mockImplementation((name): unknown => name === 'sessionPersistence' ? undefined : get(name))
  let joined = false
  const disposal = f.recovery.dispose().then(() => { joined = true }, (error: unknown) => { joined = true; throw error })
  const cleanup = expect(disposal).rejects.toThrow('cleanup remains uncertain')
  await Promise.resolve(); expect(joined).toBe(false)
  release.resolve(undefined); await refused; await cleanup
  lookup.mockRestore()
  expect(f.ctx.sessions.get(p.childSessionId)).toBeUndefined()
  const reopened = await f.ctx.sessionData.open(p.childSessionId, { mode: 'write' })
  await reopened.close()
})


it('holds restored child titles until its owned writer closes', async () => {
  const f = await fixture(true), p = await f.participant('title-child')
  const hold = f.ctx.sessionTitle.hold.bind(f.ctx.sessionTitle), releases: boolean[] = []
  vi.spyOn(f.ctx.sessionTitle, 'hold').mockImplementation((session) => {
    const value = hold(session)
    return { ...value, async release() {
      releases.push(f.ctx.sessions.get(session.id) === undefined && f.ctx.sessionPersistence.durableLog(session) === undefined)
      await value.release()
    } }
  })
  const restored = await f.recovery.resolve(p)
  if (!restored) throw new Error('missing generated child')
  expect(() => f.ctx.sessionTitle.rename(restored.session, 'refused')).toThrow('held')
  await f.recovery.dispose(); expect(releases).toEqual([true])
})
