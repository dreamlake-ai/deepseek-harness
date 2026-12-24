/** Per-session title admission closes before deferred producers and joins their settlement. */
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import { createLiveSession } from '@deepseek-ai/dsh-agent-loop-testkit'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import type { Session, SessionId } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { expect, it, onTestFinished, vi } from 'vitest'
import SessionTitleService, { type SessionTitleProviderRequest } from '../src/index.ts'
import type { SessionTitleProviderId } from '../src/types.ts'

async function fixture() {
  const ctx = new Context()
  onTestFinished(() => ctx.fiber.dispose())
  await ctx.plugin(SessionStore); await ctx.plugin(PersistedSessionDataService)
  await ctx.plugin(SessionProjectionRegistry); await ctx.plugin(AgentRegistry)
  await ctx.plugin(SessionTitleService, { fallbackMaxWords: 5, fallbackMaxBytes: 24, maxTitleBytes: 64 })
  const session = await createLiveSession(ctx, { id: brandString<SessionId>('held-title') })
  return { ctx, session }
}
function prompt(session: Session) {
  session.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'generated title input' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
  session.append('request/header', { header: { config: { provider: 'generated', model: 'fixture' } }, reason: 'initial' })
}

it.each(['resolve', 'reject'] as const)('aborts automatic work but joins its actual late %s before releasing title admission', async (branch) => {
  const { ctx, session } = await fixture()
  const entered = Promise.withResolvers<SessionTitleProviderRequest>(), release = Promise.withResolvers<undefined>()
  onTestFinished(() => { release.resolve(undefined) })
  ctx.sessionTitle.register({ id: brandString<SessionTitleProviderId>('generated'), automatic: 'all-prompts', async generate(request) {
    entered.resolve(request); await release.promise
    if (branch === 'reject') throw new Error('generated late refusal')
    return { title: 'late generated title', messageSeqs: request.messages.map(message => message.seq) }
  } })
  prompt(session); const request = await entered.promise
  const hold = ctx.sessionTitle.hold(session)
  expect(request.signal.aborted).toBe(true)
  let joined = false; void hold.ready.then(() => { joined = true })
  await Promise.resolve(); expect(joined).toBe(false)
  expect(() => ctx.sessionTitle.rename(session, 'manual')).toThrow('held')
  await expect(ctx.sessionTitle.refresh(session)).rejects.toThrow('held')
  release.resolve(undefined); await hold.ready
  expect(ctx.sessionTitle.get(session)?.source.kind).not.toBe('provider')
  await hold.release(); await hold.release()
  expect(ctx.sessionTitle.rename(session, 'after hold').title).toBe('after hold')
})

it('fences a queued fallback and provider across immediate hold release without replay', async () => {
  const { ctx, session } = await fixture(), generate = vi.fn(async () => ({ title: 'unexpected', messageSeqs: [] }))
  ctx.sessionTitle.register({ id: brandString<SessionTitleProviderId>('generated'), automatic: 'all-prompts', generate })
  prompt(session)
  const hold = ctx.sessionTitle.hold(session)
  await hold.release()
  expect(generate).not.toHaveBeenCalled()
  expect(ctx.sessionTitle.get(session)).toBeUndefined()
})

it('keeps overlapping holds independent and leaves another Session ordinary', async () => {
  const { ctx, session } = await fixture()
  const other = await createLiveSession(ctx, { id: brandString<SessionId>('ordinary-title') })
  const first = ctx.sessionTitle.hold(session), second = ctx.sessionTitle.hold(session)
  await first.release()
  expect(() => ctx.sessionTitle.rename(session, 'blocked')).toThrow('held')
  expect(ctx.sessionTitle.rename(other, 'ordinary').title).toBe('ordinary')
  await second.release()
  expect(ctx.sessionTitle.rename(session, 'released').title).toBe('released')
})

it('retains title admission when an explicit in-flight refresh rejects during the joined hold', async () => {
  const { ctx, session } = await fixture()
  prompt(session)
  await expect.poll(() => ctx.sessionTitle.get(session)).toBeDefined()
  const entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  onTestFinished(() => { release.resolve(undefined) })
  ctx.sessionTitle.register({ id: brandString<SessionTitleProviderId>('late-manual'), automatic: 'first-prompt', async generate() {
    entered.resolve(undefined); await release.promise; throw new Error('generated refresh failure')
  } })
  const refreshing = expect(ctx.sessionTitle.refresh(session)).rejects.toThrow('generated refresh failure')
  await entered.promise
  const hold = ctx.sessionTitle.hold(session)
  const joined = expect(hold.ready).rejects.toThrow('Held title work failed')
  release.resolve(undefined); await refreshing; await joined
  await expect(hold.release()).rejects.toThrow('Held title work failed')
  expect(() => ctx.sessionTitle.rename(session, 'still blocked')).toThrow('held')
})
