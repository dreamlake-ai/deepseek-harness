/** Generated Agent execution through the actual Session Remote methods and owning Gateway. */
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies, mountAgentLoopTestHarness, createLiveSession } from '@deepseek-ai/dsh-agent-loop-testkit'
import Subagents from '@deepseek-ai/dsh-subagent'
import * as Spawn from '@deepseek-ai/dsh-subagent-spawn-in-process'
import * as ToolSubagent from '@deepseek-ai/dsh-tool-subagent'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { mountWorkingDirectoryFixture } from '../../../subagent/subagent/tests/working-directory-fixture.ts'
import { LlmAdapter, createUserMessage } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import * as Managed from '@deepseek-ai/dsh-managed-command'
import { parseOpenCommandRequest } from '@deepseek-ai/dsh-managed-command'
import type { PermitIdentity } from '@deepseek-ai/dsh-managed-command'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import SessionTitleService from '@deepseek-ai/dsh-session-title'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import TypertGateway from '@deepseek-ai/dsh-api-gateway'
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import type { PeerScope, PeerId } from '@deepseek-ai/dsh-typert-protocol'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, it, onTestFinished, vi, afterEach } from 'vitest'
import { createSessionTestController } from './test-remote.ts'
import type { SessionCommandFrame } from '../src/types.ts'

afterEach(() => { vi.restoreAllMocks() })

class Adapter extends LlmAdapter {
  calls = 0
  override resolveModel(provider: string, model: string) { return Promise.resolve({ provider, id: model, name: model }) }
  body?: (options: GenerateOptions) => AsyncIterable<StreamChunk>
  async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.calls++
    if (this.body) { yield* this.body(options); return }
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text: 'generated' }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'generated' } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}
async function fixture(children = false, titles = false) {
  const directory = await mkdtemp(join(tmpdir(), 'dsh-managed-controller-'))
  const ctx = new Context(), adapter = new Adapter()
  await ctx.plugin(TypertRegistry)
  await mountAgentLoopTestDependencies(ctx)
  const persistencePlugin = await ctx.plugin(Jsonl, { root: directory, compression: 'none' })
  await ctx.plugin(AgentLoop)
  ctx.llm.registerAdapter(['generated'], adapter)
  if (children) {
    await mountWorkingDirectoryFixture(ctx); await ctx.plugin(Subagents); await ctx.plugin(Spawn, { providerName: 'spawn' }); await ctx.plugin(ToolSubagent, { provider: 'spawn', maxDepth: 1 })
  }
  const id = brandString<SessionId>('managed-root')
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id, { cwd: directory }))
  await initial.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } }])
  await initial.close()
  const agent = await ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'generated', model: 'fixture' } })
  const titlePlugin = titles
    ? await ctx.plugin(SessionTitleService, { fallbackMaxWords: 5, fallbackMaxBytes: 24, maxTitleBytes: 64 }) : undefined
  const controller = await createSessionTestController(ctx, { defaultModelSelection: () => ({ provider: 'generated', model: 'fixture' }), cwd: directory })
  await ctx.plugin(TypertGateway)
  const abort = new AbortController()
  const peer: PeerScope = { id: brandString<PeerId>('managed-peer'), ctx, principal: { kind: 'owner' }, interactions: 'answer', signal: abort.signal, dispose: async () => { abort.abort() } }
  const address = { sessionId: id, ref: parseOpenCommandRequest({ ref: { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' }, deadlineAt: 1, messageId: 'message' }).ref }
  const invoke = (method: string, request: object, who = peer) => ctx.typertGateway.invoke({ peer: who, namespace: 'session', method, args: { request } })
  const streams: AsyncIterator<unknown>[] = []
  async function observe(selected = address) {
    const stream = (await ctx.typertGateway.stream({ peer, namespace: 'session', method: 'commandObserve', args: { request: selected }, signal: abort.signal }))[Symbol.asyncIterator]()
    streams.push(stream)
    return stream
  }
  onTestFinished(async () => {
    abort.abort(); await Promise.allSettled(streams.map(stream => Promise.resolve(stream.return?.())))
    await ctx.fiber.dispose(); await agent.dispose(); await rm(directory, { recursive: true, force: true })
  })
  return { titlePlugin, ctx, controller, agent, adapter, peer, abort, address, invoke, observe, persistencePlugin, directory }
}
function permit(frame: unknown): PermitIdentity {
  expect(frame).toMatchObject({ kind: 'permit' })
  // Source-mode Gateway transport returns the real domain frame; built Loader tests cover generated schema.
  return (frame as Extract<SessionCommandFrame, { kind: 'permit' }>).request
}

it('requires the actual owner connection and a ready stream before opening', async () => {
  const f = await fixture()
  expect(() => f.controller.commandStatus(f.address)).toThrow('current owner')
  await expect(f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })).rejects.toMatchObject({ code: 'session/managed-authority' })
  expect(f.adapter.calls).toBe(0)
})

it('runs the real root only after its exact same-peer permit and returns the retained result', async () => {
  const f = await fixture(), stream = await f.observe()
  expect((await stream.next()).value).toEqual({ kind: 'ready', ...f.address })
  expect(await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })).toMatchObject({ opened: true })
  const offered = permit((await stream.next()).value)
  expect(f.adapter.calls).toBe(0)
  const other = { ...f.peer, id: brandString<PeerId>('different-peer') }
  await expect(f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } }, other)).rejects.toMatchObject({ code: 'session/managed-authority' })
  expect(f.adapter.calls).toBe(0)
  expect(await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })).toEqual({ accepted: true })
  const result: unknown = (await stream.next()).value
  expect(result).toMatchObject({ kind: 'result', result: { state: 'cut', durable: true } })
  await stream.next()
  expect(await f.invoke('commandStatus', f.address)).toMatchObject({ state: 'result', result: { state: 'cut', durable: true } })
  expect(f.adapter.calls).toBe(1)
})

it('refuses ordinary duplicate prompt and queue effects while reserved', async () => {
  const f = await fixture(), stream = await f.observe()
  await stream.next()
  await expect(f.invoke('prompt', { sessionId: f.address.sessionId, requestId: 'request', mode: 'queue', content: [{ type: 'text', text: 'bypass' }] })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await expect(f.invoke('resumeQueue', { sessionId: f.address.sessionId })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await expect(f.invoke('create', { sessionId: f.address.sessionId })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  expect(f.adapter.calls).toBe(0)
})

it('status of a cold pending identity and refused open do not resume an Agent', async () => {
  const f = await fixture()
  await f.agent.dispose()
  const data = await f.ctx.sessionData.open(f.address.sessionId, { mode: 'write' })
  const session = f.ctx.sessions.prepare(data, { mode: 'restore' })
  await data.flush(); const detach = f.ctx.sessions.enter(session); f.ctx.sessions.announce(session)
  session.append('agent/inbox/spliced', { target: 'next-turn', start: 0, inserted: [createUserMessage({ content: [{ type: 'text', text: 'retained pending' }], source: { kind: 'user' } })] })
  await data.close(); detach()
  const resume = vi.spyOn(f.ctx.agents, 'resume')
  expect(await f.invoke('commandStatus', f.address)).toEqual({ state: 'unknown', sessionId: f.address.sessionId, reason: 'not-retained' })
  const stream = await f.observe(); await stream.next()
  await expect(f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'cold' }] })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  expect(resume).not.toHaveBeenCalled(); expect(f.adapter.calls).toBe(0)
})

it('disconnect while a permit is outstanding joins without starting the adapter', async () => {
  const f = await fixture(), stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  await stream.next()
  f.abort.abort()
  await stream.return?.()
  expect(f.adapter.calls).toBe(0)
}, 10000)


it('opens an idle cold root under managed authority and releases its acquired Agent after cut', async () => {
  const f = await fixture()
  await f.agent.dispose()
  const log = await f.ctx.sessionPersistence.open(f.address.sessionId, 'write')
  const prior = await log.read()
  const seq = prior.events.length
  await log.append([{ type: 'turn/start', seq: SessionSeq(seq), time: 3, data: { turn: 2 } }, { type: 'turn/end', seq: SessionSeq(seq + 1), time: 4, data: { turn: 2, reason: { kind: 'completed' } } }]); await log.close()
  const stream = await f.observe(); await stream.next()
  expect(await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'cold generated' }] })).toMatchObject({ opened: true })
  const offered = permit((await stream.next()).value)
  expect(f.adapter.calls).toBe(0)
  await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })
  expect((await stream.next()).value).toMatchObject({ kind: 'result', result: { state: 'cut' } })
  await stream.next()
  expect(f.ctx.agents.get(f.address.sessionId)).toBeUndefined()
  expect(f.ctx.sessions.get(f.address.sessionId)).toBeUndefined()
  expect(f.adapter.calls).toBe(1)
})


it('joins every cleanup after an injected stop failure and exposes uncertainty through status', async () => {
  const f = await fixture(), attach = Managed.attachManagedAgentRoot
  let disposed = false
  vi.spyOn(Managed, 'attachManagedAgentRoot').mockImplementation(async (...args) => {
    const handle = await attach(...args)
    return { ...handle, async stop(request) { await handle.stop(request); throw new Error('injected stop failure') }, async dispose() { await handle.dispose(); disposed = true } }
  })
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  await stream.next(); f.abort.abort()
  await expect(stream.return?.()).rejects.toThrow('cleanup remains uncertain')
  expect(disposed).toBe(true); expect(f.adapter.calls).toBe(0)
  const fresh = { ...f.peer, signal: new AbortController().signal }
  expect(await f.invoke('commandStatus', f.address, fresh)).toEqual({ state: 'unknown', sessionId: f.address.sessionId, reason: 'unavailable' })
})

it('a held intake is joined after connection loss and cannot append input later', async () => {
  const f = await fixture(), entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  const original = f.ctx.attachments.admitPromptContent.bind(f.ctx.attachments)
  vi.spyOn(f.ctx.attachments, 'admitPromptContent').mockImplementation(async (...args) => { entered.resolve(undefined); await release.promise; return original(...args) })
  const stream = await f.observe(); await stream.next()
  const open = f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'held' }] })
  const failed = expect(open).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await entered.promise; f.abort.abort()
  let joined = false; const close = stream.return?.().then(() => { joined = true })
  await Promise.resolve(); await Promise.resolve(); expect(joined).toBe(false)
  release.resolve(undefined); await failed; await close
  expect(f.agent.agent.inbox.nextTurn).toHaveLength(0); expect(f.adapter.calls).toBe(0)
})

it('serves two command refs on the same borrowed root without replaying a lost open reply', async () => {
  const f = await fixture()
  for (const suffix of ['one', 'two']) {
    const address = { ...f.address, ref: { ...f.address.ref, commandId: brandString<Managed.CommandId>(suffix),
      requestId: brandString<Managed.CommandRequestId>(suffix) } }
    const stream = await f.observe(address); await stream.next()
    await f.invoke('commandOpen', { ...address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: suffix }] })
    expect(await f.invoke('commandStatus', address)).toMatchObject({ state: 'live' })
    const offered = permit((await stream.next()).value)
    expect(await f.invoke('commandOpen', { ...address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'duplicate' }] })).toEqual({ opened: false, code: 'duplicate-request' })
    await f.invoke('commandPermit', { sessionId: address.sessionId, answer: { ...offered, allow: true } })
    expect((await stream.next()).value).toMatchObject({ kind: 'result', result: { state: 'cut' } }); await stream.next()
    expect(f.ctx.agents.get(address.sessionId)).toBe(f.agent.agent)
  }
  expect(f.adapter.calls).toBe(2)
})


function toolChunks(name: string, args: string): StreamChunk[] {
  const id = brandString<ToolCallId>(name)
  return [{ type: 'block-start', index: 0, blockType: 'tool-call' }, { type: 'tool-call-delta', index: 0, id, name, argumentsDelta: args },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id, name, arguments: args } }, { type: 'finish', reason: { kind: 'tool-calls' } }]
}
const generatedText: StreamChunk[] = [{ type: 'block-start', index: 0, blockType: 'text' }, { type: 'text-delta', index: 0, text: 'generated' },
  { type: 'block-end', index: 0, block: { type: 'text', text: 'generated' } }, { type: 'finish', reason: { kind: 'stop' } }]

it('Remote permits compose the real normal child tool and wait for its actual producer before cut', async () => {
  const f = await fixture(true), counts = new Map<string, number>()
  const entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  let childTools = 0, settled = false
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated child tool', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) { expect(exec.agent).not.toBe(f.agent.agent); childTools++; return 'generated child tool result' } }))
  f.adapter.body = async function* () {
    const owner = f.ctx.agents.currentInitiator()!, count = (counts.get(owner.id) ?? 0) + 1; counts.set(owner.id, count)
    if (owner === f.agent.agent && count === 1) yield* toolChunks('subagent', JSON.stringify({ description: 'generated child', prompt: 'generated fixture' }))
    else if (owner !== f.agent.agent && count === 1) { entered.resolve(undefined); await release.promise; yield* toolChunks('owned', '{}') }
    else yield* generatedText
  }
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  const effects: string[] = []
  const result = (async () => {
    for (let n = 0; n < 64; n++) {
      const item = await stream.next(), frame = item.value as SessionCommandFrame
      if (frame.kind === 'result') { settled = true; await stream.next(); return frame.result }
      const offered = permit(frame); effects.push(offered.effect)
      await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })
    }
    throw new Error('fixture permit bound')
  })()
  onTestFinished(() => { release.resolve(undefined) })
  await entered.promise; expect(settled).toBe(false); expect(childTools).toBe(0)
  release.resolve(undefined)
  const final = await result; expect(final).toMatchObject({ state: 'cut', durable: true })
  if (final.state !== 'cut') throw new Error('missing cut')
  expect(new Set(final.cut.turns.map(t => t.sessionId)).size).toBe(2)
  expect(childTools).toBe(1); expect(effects.filter(e => e === 'activation')).toHaveLength(1)
})

it('retains uncertainty if cleanup fails after an otherwise durable cut', async () => {
  const f = await fixture(false, true), attach = Managed.attachManagedAgentRoot
  vi.spyOn(Managed, 'attachManagedAgentRoot').mockImplementation(async (...args) => {
    const handle = await attach(...args)
    return { ...handle, async dispose() { await handle.dispose(); throw new Error('injected final cleanup failure') } }
  })
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  const offered = permit((await stream.next()).value)
  await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })
  expect((await stream.next()).value).toMatchObject({ kind: 'result', result: { state: 'cut' } })
  await expect(stream.next()).rejects.toThrow('cleanup remains uncertain')
  expect(() => f.ctx.sessionTitle.rename(f.agent.agent.session, 'still held')).toThrow('held')
  expect(await f.invoke('commandStatus', f.address)).toMatchObject({ state: 'unknown', reason: 'unavailable' })
  await expect(f.invoke('prompt', { sessionId: f.address.sessionId, requestId: 'ordinary', mode: 'queue', content: [{ type: 'text', text: 'refused' }] })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
})

async function completedCold(f: Awaited<ReturnType<typeof fixture>>) {
  await f.agent.dispose()
  const log = await f.ctx.sessionPersistence.open(f.address.sessionId, 'write'), prior = await log.read(), seq = prior.events.length
  await log.append([{ type: 'turn/start', seq: SessionSeq(seq), time: 3, data: { turn: 2 } }, { type: 'turn/end', seq: SessionSeq(seq + 1), time: 4, data: { turn: 2, reason: { kind: 'completed' } } }]); await log.close()
}

it('disposes an acquired cold Agent when input intake refuses after resume', async () => {
  const f = await fixture(); await completedCold(f)
  const resume = vi.spyOn(f.ctx.agents, 'resume'), stream = await f.observe(); await stream.next()
  await expect(f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: ' ' }] })).rejects.toMatchObject({ code: 'gateway/bad-request' })
  await stream.return?.()
  expect(resume).toHaveBeenCalledTimes(1)
  expect(f.ctx.agents.get(f.address.sessionId)).toBeUndefined(); expect(f.ctx.sessions.get(f.address.sessionId)).toBeUndefined()
  expect(f.adapter.calls).toBe(0)
})

it('refuses a stored suffix added between cold observation and writer acquisition', async () => {
  const f = await fixture(); await completedCold(f)
  const resume = f.ctx.agents.resume.bind(f.ctx.agents)
  vi.spyOn(f.ctx.agents, 'resume').mockImplementation(async (request) => {
    const log = await f.ctx.sessionPersistence.open(f.address.sessionId, 'write'), prior = await log.read(), seq = prior.events.length
    await log.append([{ type: 'turn/start', seq: SessionSeq(seq), time: 5, data: { turn: 3 } }, { type: 'turn/end', seq: SessionSeq(seq + 1), time: 6, data: { turn: 3, reason: { kind: 'completed' } } }]); await log.close()
    return resume(request)
  })
  const stream = await f.observe(); await stream.next()
  await expect(f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'must not append' }] })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await stream.return?.()
  expect(f.ctx.agents.get(f.address.sessionId)).toBeUndefined(); expect(f.ctx.sessions.get(f.address.sessionId)).toBeUndefined()
  expect(f.adapter.calls).toBe(0)
})

it('recovers a cold existing-marker tail through explicit flush without another restore marker', async () => {
  const f = await fixture(); await f.agent.dispose()
  const stream = await f.observe(); await stream.next()
  expect(await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })).toMatchObject({ opened: true })
  const offered = permit((await stream.next()).value)
  expect(f.adapter.calls).toBe(0)
  await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })
  expect((await stream.next()).value).toMatchObject({ kind: 'result', result: { state: 'cut', durable: true } })
  await stream.next()
  expect(f.ctx.agents.get(f.address.sessionId)).toBeUndefined()
  expect(f.ctx.sessions.get(f.address.sessionId)).toBeUndefined(); expect(f.adapter.calls).toBe(1)
  const stored = await f.ctx.sessionPersistence.open(f.address.sessionId, 'read')
  try { expect((await stored.read()).events.filter(row => row.type === 'session/end-seed')).toHaveLength(1) } finally { await stored.close() }
})

it('deduplicates complete pending permit identities within the queue budget', async () => {
  const f = await fixture(), attach = Managed.attachManagedAgentRoot
  vi.spyOn(Managed, 'attachManagedAgentRoot').mockImplementation((ctx, agent, options) => attach(ctx, agent, {
    ...options, authority: { publish(request) { for (let n = 0; n < 100; n++) options.authority.publish(request) } },
  }))
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  const offered = permit((await stream.next()).value)
  await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })
  expect((await stream.next()).value).toMatchObject({ kind: 'result', result: { state: 'cut' } }); await stream.next()
  expect(f.adapter.calls).toBe(1)
})

it('closes admission when the pending permit sink overflows before any model effect', async () => {
  const f = await fixture(), attach = Managed.attachManagedAgentRoot, published = Promise.withResolvers<undefined>()
  vi.spyOn(Managed, 'attachManagedAgentRoot').mockImplementation((ctx, agent, options) => attach(ctx, agent, {
    ...options, authority: { publish(request) { try { for (let n = 0; n < 65; n++) options.authority.publish({ ...request, permitId: brandString<Managed.PermitId>(`overflow-${n}`) }) } finally { published.resolve(undefined) } } },
  }))
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] }).catch(() => undefined)
  await published.promise
  await stream.return?.()
  expect(await f.invoke('commandStatus', f.address)).toMatchObject({ state: 'unknown', reason: 'unavailable' })
  expect(f.adapter.calls).toBe(0)
})

it('an exact Remote stop waits for a held child producer to settle before returning', async () => {
  const f = await fixture(true), entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  let rootCalls = 0
  f.adapter.body = async function* (options) {
    if (f.ctx.agents.currentInitiator() === f.agent.agent) {
      if (++rootCalls === 1) yield* toolChunks('subagent', JSON.stringify({ description: 'held child', prompt: 'generated fixture' }))
      else yield* generatedText
    } else { entered.resolve(undefined); await release.promise; if (!options.signal?.aborted) yield* generatedText }
  }
  onTestFinished(() => { release.resolve(undefined) })
  const stream = await f.observe(); await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'held child' }] })
  const observed = (async () => {
    for (let n = 0; n < 64; n++) {
      const item = await stream.next()
      if (item.done) return undefined
      const frame = item.value as SessionCommandFrame
      if (frame.kind === 'result') { await stream.next(); return frame.result }
      const request = permit(frame)
      await f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...request, allow: true } })
    }
    throw new Error('fixture control bound')
  })()
  await entered.promise
  let settled = false
  const stop = f.invoke('commandStop', { sessionId: f.address.sessionId, request: { ref: f.address.ref, stopId: 'explicit-stop', cause: 'user-cancel' } }).then((value) => { settled = true; return value })
  await Promise.resolve(); await Promise.resolve(); expect(settled).toBe(false)
  release.resolve(undefined)
  expect(await stop).toMatchObject({ state: 'stopping', result: { state: 'unresolved' } })
  expect(await observed).toMatchObject({ state: 'unresolved' })
  expect(f.agent.agent.session.snapshotEvents().some(event => event.type === 'managed-command/record' && event.data.op === 'cut')).toBe(false)
})


it('keeps ordinary reads available without persistence and refuses managed admission before effects', async () => {
  const ctx = new Context()
  onTestFinished(() => ctx.fiber.dispose())
  await ctx.plugin(TypertRegistry)
  await mountAgentLoopTestDependencies(ctx)
  await mountAgentLoopTestHarness(ctx)
  const controller = await createSessionTestController(ctx, { defaultModelSelection: () => ({ provider: 'generated', model: 'fixture' }), cwd: '/workspace' })
  await ctx.plugin(TypertGateway)
  expect(ctx.get('sessionPersistence')).toBeUndefined()
  const id = brandString<SessionId>('ordinary-without-persistence')
  await createLiveSession(ctx, { id, meta: { cwd: '/workspace' } })
  await expect(controller.state({ sessionId: id }, new AbortController().signal)).resolves.toMatchObject({ active: false })
  const resume = vi.spyOn(ctx.agents, 'resume')
  const signal = new AbortController().signal
  const peer: PeerScope = { id: brandString<PeerId>('missing-persistence'), ctx, principal: { kind: 'owner' }, interactions: 'answer', signal, dispose: async () => {} }
  const request = { sessionId: id, ref: { version: 1, commandId: 'missing', requestId: 'missing', attemptId: 'missing', launchId: 'missing' } }
  const stream = (await ctx.typertGateway.stream({ peer, namespace: 'session', method: 'commandObserve', args: { request }, signal }))[Symbol.asyncIterator]()
  await expect(stream.next()).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  expect(resume).not.toHaveBeenCalled()
  await expect(controller.state({ sessionId: id }, signal)).resolves.toMatchObject({ active: false })
})

it('unloads the exact persistence scope and joins its permit-blocked command before replacement', async () => {
  const f = await fixture(), stream = await f.observe()
  await stream.next()
  await f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated' }] })
  const offered = permit((await stream.next()).value)
  await f.persistencePlugin.dispose()
  await expect(stream.return?.()).rejects.toThrow('cleanup remains uncertain')
  expect(f.adapter.calls).toBe(0)
  await expect(f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await f.ctx.plugin(Jsonl, { root: f.directory, compression: 'none' })
  await expect(f.invoke('commandPermit', { sessionId: f.address.sessionId, answer: { ...offered, allow: true } })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  expect(f.adapter.calls).toBe(0)
  const resume = vi.spyOn(f.ctx.agents, 'resume')
  expect(await f.invoke('commandStatus', f.address)).toMatchObject({ state: 'unknown', reason: 'unavailable' })
  expect(resume).not.toHaveBeenCalled()
}, 10000)

it('joins a held normal root flush after peer loss without attaching or appending input', async () => {
  const f = await fixture(), entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  const original = f.ctx.sessions.flush.bind(f.ctx.sessions), attach = vi.spyOn(Managed, 'attachManagedAgentRoot')
  vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (...args) => {
    entered.resolve(undefined); await release.promise; return original(...args)
  })
  onTestFinished(() => { release.resolve(undefined) })
  const stream = await f.observe(); await stream.next()
  const opening = f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'held flush' }] })
  const refused = expect(opening).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await entered.promise; f.abort.abort()
  let joined = false
  const closing = stream.return?.().then(() => { joined = true })
  await Promise.resolve(); await Promise.resolve(); expect(joined).toBe(false)
  expect(attach).not.toHaveBeenCalled()
  release.resolve(undefined); await refused; await closing
  expect(attach).not.toHaveBeenCalled(); expect(f.adapter.calls).toBe(0)
  expect(f.agent.agent.inbox.nextTurn).toHaveLength(0)
})


it.each(['peer', 'title-service'] as const)('joins a held title drain after %s withdrawal with no managed launch', async (withdrawal) => {
  const f = await fixture(false, true), entered = Promise.withResolvers<undefined>(), release = Promise.withResolvers<undefined>()
  const title = f.ctx.sessionTitle, original = title.hold.bind(title), attach = vi.spyOn(Managed, 'attachManagedAgentRoot')
  vi.spyOn(title, 'hold').mockImplementation((session) => {
    const held = original(session)
    return { ...held, ready: (async () => { entered.resolve(undefined); await release.promise; await held.ready })() }
  })
  onTestFinished(() => { release.resolve(undefined) })
  const stream = await f.observe(); await stream.next()
  const opening = f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated held title' }] })
  const refused = expect(opening).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await entered.promise
  if (withdrawal === 'peer') f.abort.abort()
  else await f.titlePlugin?.dispose()
  let joined = false
  const closing = stream.return?.().finally(() => { joined = true })
  const cleanup = withdrawal === 'title-service' ? expect(closing).rejects.toThrow('cleanup remains uncertain') : closing
  await Promise.resolve(); expect(joined).toBe(false); expect(attach).not.toHaveBeenCalled()
  release.resolve(undefined); await refused; await cleanup
  expect(f.adapter.calls).toBe(0); expect(attach).not.toHaveBeenCalled()
})

it('pins title-service absence at reservation and refuses a newly mounted service before input', async () => {
  const f = await fixture(), attach = vi.spyOn(Managed, 'attachManagedAgentRoot')
  const stream = await f.observe(); await stream.next()
  await f.ctx.plugin(SessionTitleService, { fallbackMaxWords: 5, fallbackMaxBytes: 24, maxTitleBytes: 64 })
  await expect(f.invoke('commandOpen', { ...f.address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'refused' }] })).rejects.toMatchObject({ code: 'session/managed-unavailable' })
  await expect(stream.return?.()).rejects.toThrow('cleanup remains uncertain')
  expect(attach).not.toHaveBeenCalled(); expect(f.adapter.calls).toBe(0)
})
