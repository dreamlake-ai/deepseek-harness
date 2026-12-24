import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm, open } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { attachManagedAgentRoot, parseOpenCommandRequest, parseStopCommandRequest } from '../src/index.ts'
import type { CommandId, ManagedAgentHandle, PermitIdentity } from '../src/index.ts'

afterEach(() => vi.restoreAllMocks())
function barrier() {
  let resolve = () => {}
  const promise = new Promise<void>((done) => { resolve = done })
  return { promise, resolve }
}
class Adapter extends LlmAdapter {
  calls = 0
  firstReads = 0
  override resolveModel(provider: string, id: string) { return Promise.resolve({ provider, id, name: id }) }
  stream(_options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.calls++
    const first = () => { this.firstReads++ }
    return { async *[Symbol.asyncIterator]() { first(); yield { type: 'finish', reason: { kind: 'stop' } } } }
  }
}
async function fixture() {
  const dir = await mkdtemp(join(tmpdir(), 'dsh-managed-service-')), ctx = new Context(), adapter = new Adapter()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root: dir, compression: 'none' })
  await ctx.plugin(AgentLoop, {})
  ctx.llm.registerAdapter(['generated'], adapter)
  const id = brandString<SessionId>('owned')
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id))
  await initial.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } }])
  await initial.close()
  const owner = await ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'generated', model: 'fixture' } })
  let handle: ManagedAgentHandle | undefined, valid = true, automatic = true
  const permits: PermitIdentity[] = [], offered = barrier(), attachmentAbort = new AbortController()
  const options = {
    signal: attachmentAbort.signal,
    clock: { wallNow: Date.now, monotonicNow: () => performance.now(), schedule: (ms: number, callback: () => void) => {
      const timer = setTimeout(callback, ms); return () =>{  clearTimeout(timer) }
    } },
    assertCurrent() { if (!valid) throw new Error('current authority lost') },
    authority: { publish(request: PermitIdentity) {
      permits.push(request); offered.resolve(); if (automatic) handle!.answerPermit({ ...request, allow: true })
    } },
  }
  onTestFinished(async () => {
    await handle?.dispose(); await owner.dispose(); await ctx.fiber.dispose(); await rm(dir, { recursive: true, force: true })
  })
  const message = createUserMessage({ content: [{ type: 'text', text: 'immutable' }], source: { kind: 'user' } })
  const request = parseOpenCommandRequest({ ref: { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' },
    messageId: message.id, deadlineAt: Date.now() + 30000 })
  return { ctx, agent: owner.agent, owner, adapter, dir, options, permits, offered, attachmentAbort, message, request,
    manual() { automatic = false }, deny() { valid = false },
    get handle() { return handle! },
    async attach() { handle = await attachManagedAgentRoot(ctx, owner.agent, options); return handle },
    async start(input = message) {
      const result = await handle!.open(request, input); if (!result.opened) throw new Error(result.code); return result.command
    },
  }
}
async function tick() { await new Promise<void>(resolve => setImmediate(resolve)) }

// Actual owning persistence with deterministic barriers at its injected interfaces.
describe('managed foreground service races', () => {
  it('does not return a ready attachment while recovery is pending; abort joins the bounded reader', async () => {
    const f = await fixture(), entered = barrier(), release = barrier(), closed = barrier()
    const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
      const view = original(session)!
      return { ...view, async *recoveryEntries(options) {
        entered.resolve()
        try { await release.promise; options?.signal?.throwIfAborted(); yield* view.recoveryEntries!(options) }
        finally { closed.resolve() }
      } }
    })
    const attach = f.attach(); const outcome = attach.catch((error: unknown) => error)
    await entered.promise; f.attachmentAbort.abort(); await tick()
    let joined = false; void outcome.then(() => { joined = true }); await tick(); expect(joined).toBe(false)
    release.resolve(); await expect(outcome).resolves.toBeInstanceOf(Error); await closed.promise
    expect(f.adapter.calls).toBe(0)
  })

  it.each(['missing-writer', 'nonempty-inbox', 'unresolved-history'] as const)('refuses %s with no delivered prompt', async (kind) => {
    const f = await fixture()
    if (kind === 'missing-writer') vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue(undefined)
    if (kind === 'nonempty-inbox') f.agent.send(f.message, 'next-turn', false)
    if (kind === 'unresolved-history') {
      // A required open record is restored through the normal full parser.
      await f.owner.dispose()
      const data = await f.ctx.sessionPersistence.open(f.agent.id, 'write')
      const rows = await data.read()
      await data.append([{ type: 'managed-command/record', seq: SessionSeq(rows.events.length), time: 1,
        data: { ref: f.request.ref, op: 'opened', deadlineAt: f.request.deadlineAt, messageId: f.message.id } }])
      await data.close()
      const owner = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
      onTestFinished(() => owner.dispose())
      await expect(attachManagedAgentRoot(f.ctx, owner.agent, f.options)).rejects.toThrow()
    } else await expect(f.attach()).rejects.toThrow()
    expect(f.adapter.calls).toBe(0)
  })

  it('keeps admission before a held real fsync and refuses after final authority loss', async () => {
    const f = await fixture(); await f.attach()
    const fd = await open(join(f.dir, 'probe'), 'w'), proto = Object.getPrototypeOf(fd) as typeof fd; await fd.close()
    // oxlint-disable-next-line typescript/unbound-method -- The exact FileHandle receiver is supplied below.
    const original = proto.sync
    const entered = barrier(), release = barrier()
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: typeof fd) { entered.resolve(); await release.promise; return original.call(this) })
    const command = await f.start(); await entered.promise
    expect(f.permits).toEqual([]); expect(f.adapter.calls).toBe(0)
    f.deny(); release.resolve()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(f.adapter.firstReads).toBe(0)
  })

  it.each(['agent', 'session', 'writer'] as const)('rechecks exact %s after permit acquisition without entering the adapter', async (kind) => {
    const f = await fixture(); f.manual(); await f.attach()
    const command = await f.start(); await f.offered.promise
    f.handle.answerPermit({ ...f.permits[0]!, allow: true })
    const spy = (() => {
      if (kind === 'agent') return vi.spyOn(f.ctx.agents, 'get').mockReturnValue(undefined)
      if (kind === 'session') return vi.spyOn(f.ctx.sessions, 'get').mockReturnValue(undefined)
      return vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue(undefined)
    })()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(f.adapter.calls).toBe(0)
    spy.mockRestore()
  })

  it('checks authority again after another final listener awaits, with lazy first-next still unentered', async () => {
    const f = await fixture(), entered = barrier(), release = barrier()
    await f.attach()
    f.ctx.on('llm/dispatch-admission', async () => { entered.resolve(); await release.promise })
    const command = await f.start(); await entered.promise; await f.offered.promise
    f.deny(); release.resolve()
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect([f.adapter.calls, f.adapter.firstReads]).toEqual([0, 0])
  })

  it('retains actual driver/disposer ownership until a second guard disposer joins', async () => {
    const f = await fixture(), entered = barrier(), release = barrier(); await f.attach()
    f.ctx.on('llm/dispatch-admission', (_options, install) =>{  install({ run: start => start(), async dispose() { entered.resolve(); await release.promise } }) })
    const command = await f.start(); await entered.promise
    let settled = false; void command.result.then(() => { settled = true }); await tick(); expect(settled).toBe(false)
    await expect(f.handle.open(f.request, f.message)).rejects.toThrow()
    release.resolve(); expect(await command.result).toMatchObject({ state: 'cut' })
  })

  it('does not select a cut while the actual whenIdle driver promise remains owned', async () => {
    const f = await fixture(), entered = barrier(), release = barrier(); await f.attach()
    const original = f.agent.whenIdle.bind(f.agent)
    const spy = vi.spyOn(f.agent, 'whenIdle').mockImplementation(async () => { await original(); entered.resolve(); await release.promise })
    const command = await f.start(); await entered.promise
    expect(f.handle.observe().phase).toBe('open')
    release.resolve(); expect(await command.result).toMatchObject({ state: 'cut' }); spy.mockRestore()
  })

  it.each(['false', 'reject'] as const)('retains unresolved ownership after a %s final owning ACK', async (fault) => {
    const f = await fixture()
    const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
    let acknowledgements = 0
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
      const view = original(session)!
      return { ...view, async acknowledge() {
        acknowledgements++
        if (acknowledgements >= 2) {
          if (fault === 'reject') throw new Error('generated fsync failure')
          const ack = await view.acknowledge()
          // A stale owning end must make the journal's equality check fail.
          return { ...ack, through: { ...ack.through, seq: SessionSeq(0) } }
        }
        return view.acknowledge()
      } }
    })
    await f.attach(); const command = await f.start()
    expect(await command.result).toMatchObject({ state: 'unresolved', code: 'flush-failed' })
    expect(f.adapter.calls).toBe(1)
  })

  it('bounds publication facts and poisons overflow instead of throwing a contained observer veto', async () => {
    const f = await fixture(), entered = barrier(), release = barrier(); await f.attach()
    f.ctx.on('agent/pre-step', async (_payload, next) => { entered.resolve(); await release.promise; return next() })
    const command = await f.start(); await entered.promise
    expect(() => {
      for (let index = 0; index < 8193; index++) f.ctx.emit('agent/inbox/claimed', { agent: f.agent, message: f.message, turn: 2 })
    }).not.toThrow()
    expect(f.handle.observe().poisoned).toBe(true)
    release.resolve(); expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(f.adapter.calls).toBe(0)
  })

  it('snapshots caller message before delivery and never redelivers a conflicting request', async () => {
    const f = await fixture(), entered = barrier(), release = barrier(); await f.attach()
    f.ctx.on('agent/pre-step', async (_payload, next) => { entered.resolve(); await release.promise; return next() })
    const input = structuredClone(f.message)
    const command = await f.start(input); await entered.promise
    input.content = [{ type: 'text', text: 'mutated after delivery' }]
    release.resolve(); expect(await command.result).toMatchObject({ state: 'cut' })
    expect(await f.handle.open({ ...f.request, ref: { ...f.request.ref, commandId: brandString<CommandId>('different') } }, f.message))
      .toMatchObject({ opened: false, code: 'request-conflict' })
    expect(f.adapter.calls).toBe(1)
  })

  it('a wrong-command stop has no cancellation effect and a pending-permit stop cannot dispatch', async () => {
    const f = await fixture(); f.manual(); await f.attach()
    const command = await f.start(); await f.offered.promise
    expect(await f.handle.stop(parseStopCommandRequest({ ref: { ...f.request.ref, commandId: 'other' }, stopId: 'stop', cause: 'user-cancel' })))
      .toEqual({ state: 'wrong-command' })
    expect(f.handle.observe().phase).toBe('open')
    await f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(f.adapter.calls).toBe(0)
    expect(f.handle.answerPermit({ ...f.permits[0]!, allow: true })).toBe(false)
  })

  it('revalidates current authority after the final cut ACK before publishing a durable cut', async () => {
    const f = await fixture(), entered = barrier(), release = barrier()
    const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
    let count = 0
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
      const view = original(session)!
      return { ...view, async acknowledge() {
        const ack = await view.acknowledge()
        if (++count === 3) { entered.resolve(); await release.promise }
        return ack
      } }
    })
    await f.attach(); const command = await f.start(); await entered.promise
    expect(f.handle.observe().phase).toBe('sealed')
    f.deny(); release.resolve()
    expect(await command.result).toMatchObject({ state: 'unresolved', code: 'flush-failed' })
    expect(f.adapter.calls).toBe(1)
  })

  it('poisons a delivery throw after real inbox insertion instead of reporting no effect', async () => {
    const f = await fixture(); await f.attach()
    const followup = f.agent.followup.bind(f.agent)
    vi.spyOn(f.agent, 'followup').mockImplementation((message) => { followup(message); throw new Error('after actual delivery') })
    const command = await f.start()
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(f.handle.observe().poisoned).toBe(true)
  })

  it('joins a concurrent open when disposal starts before its caller resumes', async () => {
    const f = await fixture(); await f.attach()
    const pending = f.start()
    const dispose = f.handle.dispose()
    const command = await pending
    await dispose
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    await expect(f.handle.open(f.request, f.message)).rejects.toThrow()
    expect(f.adapter.calls).toBe(0)
  })

  it('an extra inbox message published at turn end poisons before cut, with emit errors contained', async () => {
    const f = await fixture(); await f.attach()
    f.ctx.on('session/event', (session, event) => {
      if (session === f.agent.session && event.type === 'turn/end') {
        f.ctx.emit('agent/inbox/inserted', { agent: f.agent,
          message: createUserMessage({ content: [{ type: 'text', text: 'late' }], source: { kind: 'user' } }) })
      }
    })
    const command = await f.start()
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(f.adapter.calls).toBe(1)
  })

  it('a reentrant stop during turn publication remains unresolved without a model entry or repeated permit', async () => {
    const f = await fixture(); await f.attach()
    let stopped: ReturnType<ManagedAgentHandle['stop']> | undefined
    f.ctx.on('session/event', (session, event) => {
      if (session === f.agent.session && event.type === 'turn/start') {
        stopped = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'reentrant', cause: 'user-cancel' }))
      }
    })
    const command = await f.start()
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(await stopped).toMatchObject({ result: { state: 'unresolved' } })
    expect(f.adapter.calls).toBe(0); expect(f.permits).toEqual([])
  })

})
