import { describe, expect, it, onTestFinished } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { attachManagedAgentRoot, createSessionCommandJournal, parseOpenCommandRequest, parseStopCommandRequest } from '../src/index.ts'
import type { CommandRequestId, ManagedAgentHandle, PermitIdentity } from '../src/index.ts'

function barrier() {
  let resolve = () => {}
  const promise = new Promise<void>((done) => { resolve = done })
  return { promise, resolve }
}
const clock = { wallNow: Date.now, monotonicNow: () => performance.now(), schedule: (ms: number, callback: () => void) => {
  const timer = setTimeout(callback, ms); return () =>{  clearTimeout(timer) }
} }
const text: StreamChunk[] = [{ type: 'block-start', index: 0, blockType: 'text' },
  { type: 'text-delta', index: 0, text: 'generated' }, { type: 'block-end', index: 0, block: { type: 'text', text: 'generated' } },
  { type: 'finish', reason: { kind: 'stop' } }]
const tool: StreamChunk[] = [{ type: 'block-start', index: 0, blockType: 'tool-call' },
  { type: 'tool-call-delta', index: 0, id: brandString<ToolCallId>('call'), name: 'owned', argumentsDelta: '{}' },
  { type: 'block-end', index: 0, block: { type: 'tool-call', id: brandString<ToolCallId>('call'), name: 'owned', arguments: '{}' } },
  { type: 'finish', reason: { kind: 'tool-calls' } }]
class Adapter extends LlmAdapter {
  calls = 0
  entered = barrier()
  body: (options: GenerateOptions, call: number) => AsyncIterable<StreamChunk> = async function* () { yield* text }
  override resolveModel(provider: string, model: string) { return Promise.resolve({ provider, id: model, name: model }) }
  stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.calls++; this.entered.resolve()
    return this.body(options, this.calls)
  }
}
async function fixture(compression: 'none' | 'zstd' = 'none', attach = true) {
  const root = await mkdtemp(join(tmpdir(), 'dsh-managed-agent-'))
  const ctx = new Context(), adapter = new Adapter()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root, compression })
  await ctx.plugin(AgentLoop, {})
  ctx.llm.registerAdapter(['generated'], adapter)
  const id = brandString<SessionId>('foreground-root')
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id))
  await initial.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } }])
  await initial.close()
  const owner = await ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'generated', model: 'fixture' } })
  const agent = owner.agent
  let handle: ManagedAgentHandle | undefined
  let allowed = true
  const permits: PermitIdentity[] = []
  let answer = true
  const offered = barrier()
  const options = { clock, assertCurrent: () => { if (!allowed) throw new Error('authority lost') },
    authority: { publish(request: PermitIdentity) {
      permits.push(request); offered.resolve()
      if (answer) handle!.answerPermit({ ...request, allow: true })
    } } }
  if (attach) handle = await attachManagedAgentRoot(ctx, agent, options)
  onTestFinished(async () => {
    await handle?.dispose(); await owner.dispose(); await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true })
  })
  const message = createUserMessage({ content: [{ type: 'text', text: 'owned prompt' }], source: { kind: 'user' } })
  const request = parseOpenCommandRequest({ ref: { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' },
    messageId: message.id, deadlineAt: Date.now() + 30000 })
  return { ctx, agent, owner, adapter, root, options, message, request, permits, offered,
    get handle() { return handle! }, set handle(value: ManagedAgentHandle) { handle = value },
    deny: () => { allowed = false }, manual: () => { answer = false } }
}
async function opened(f: Awaited<ReturnType<typeof fixture>>) {
  const result = await f.handle.open(f.request, f.message)
  if (!result.opened) throw new Error(result.code)
  return result.command
}

// These are real AgentLoop, full persisted-data restore and owning JSONL files.
// The generated host mounts no job, goal or child producer; it is not a runtime qualification.
describe('managed foreground Agent composition', () => {
  it.each(['none', 'zstd'] as const)('runs a real %s restored Agent, cuts and recovers exact persisted attribution', async (compression) => {
    const f = await fixture(compression, false)
    const nested: string[] = []
    const publication: string[] = []
    f.ctx.on('session/event', (session, event) => {
      if (session !== f.agent.session) return
      if (event.type === 'managed-command/record' && publication.length) nested.push(event.type)
      publication.push(event.type)
    })
    f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
    f.ctx.on('session/event', (session) => { if (session === f.agent.session) publication.pop() })
    const command = await opened(f)
    expect(await command.result).toMatchObject({ state: 'cut', durable: true, cut: { operations: 1, turns: [{ messageId: f.message.id }] } })
    expect(f.adapter.calls).toBe(1); expect(f.permits.map(p => p.effect)).toEqual(['model'])
    expect(nested).toEqual([])
    expect(await f.handle.open(f.request, f.message)).toEqual({ opened: false, code: 'duplicate-request' })
    await f.handle.dispose(); await f.owner.dispose()
    const owner = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
    onTestFinished(() => owner.dispose())
    const recovered = await createSessionCommandJournal(owner.agent.session, f.ctx.sessionPersistence)
    expect(recovered).toMatchObject({ status: 'ready', prior: { state: 'cut', ref: f.request.ref, cut: { operations: 1 } } })
  })

  it('runs a foreground tool between two exact model permits without wrapping results', async () => {
    const f = await fixture()
    let toolCalls = 0
    f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated foreground fixture', parameters: {},
      output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
      async execute() { toolCalls++; return 'tool result' } }))
    f.adapter.body = async function* (_options, call) { yield* call === 1 ? tool : text }
    const command = await opened(f)
    expect(await command.result).toMatchObject({ state: 'cut', cut: { operations: 1 } })
    expect(f.adapter.calls).toBe(2); expect(toolCalls).toBe(1)
    expect(f.permits.map(p => p.effect)).toEqual(['model', 'tool', 'model'])
  })

  it('withholds adapter construction until the exact permit and rejects mismatched/replayed answers', async () => {
    const f = await fixture(); f.manual()
    const command = await opened(f); await f.offered.promise
    expect(f.adapter.calls).toBe(0)
    const permit = f.permits[0]!
    expect(f.handle.answerPermit({ ...permit, effect: 'tool', allow: true })).toBe(false)
    expect(f.handle.answerPermit({ ...permit, allow: true })).toBe(true)
    expect(f.handle.answerPermit({ ...permit, allow: true })).toBe(false)
    expect(await command.result).toMatchObject({ state: 'cut' }); expect(f.adapter.calls).toBe(1)
  })

  it('loses current host authority while permission is pending: zero adapter entry and unresolved ownership', async () => {
    const f = await fixture(); f.manual()
    const command = await opened(f); await f.offered.promise
    f.handle.answerPermit({ ...f.permits[0]!, allow: true }); f.deny()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(f.adapter.calls).toBe(0)
  })

  it('joins an entered model and its slow teardown on stop before selecting a stopped cut', async () => {
    const f = await fixture(), aborted = barrier(), release = barrier()
    f.adapter.body = async function* (options) {
      options.signal!.addEventListener('abort', () =>{  aborted.resolve() }, { once: true })
      await aborted.promise; await release.promise
      throw new Error('generated aborted model')
    }
    const command = await opened(f); await f.adapter.entered.promise
    let settled = false
    void command.result.then(() => { settled = true })
    const stop = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
    await aborted.promise; await Promise.resolve(); expect(settled).toBe(false)
    release.resolve()
    expect(await stop).toMatchObject({ result: { state: 'cut', cut: { kind: 'stopped' } } })
    expect(f.adapter.calls).toBe(1)
  })

  it('poisons unexpected inserted input before a held pre-step reaches the model', async () => {
    const f = await fixture(), entered = barrier(), release = barrier()
    f.ctx.on('agent/pre-step', async (_payload, next) => { entered.resolve(); await release.promise; return next() })
    const command = await opened(f); await entered.promise
    f.agent.inject(createUserMessage({ content: [{ type: 'text', text: 'unattributed' }], source: { kind: 'user' } }))
    release.resolve()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(f.adapter.calls).toBe(0)
    await expect(f.handle.open({ ...f.request, ref: { ...f.request.ref, requestId: brandString<CommandRequestId>('other') } }, f.message)).rejects.toThrow()
  })

  it('requires actual idle maintenance and refuses duplicate attachment without disturbing the owner', async () => {
    const f = await fixture(), release = barrier()
    await expect(attachManagedAgentRoot(f.ctx, f.agent, f.options)).rejects.toThrow()
    const maintenance = f.agent.runMaintenance(async () => release.promise)
    await expect(f.handle.open(f.request, f.message)).rejects.toThrow()
    expect(f.adapter.calls).toBe(0); release.resolve(); await maintenance
    expect(await (await opened(f)).result).toMatchObject({ state: 'cut' })
  })

  it('detaches its listeners after joined disposal and leaves an ordinary Agent usable', async () => {
    const f = await fixture()
    await f.handle.dispose()
    f.agent.followup(f.message); await f.agent.whenIdle()
    expect(f.adapter.calls).toBe(1); expect(f.permits).toEqual([])
    // A live-written handle needs normal close/restore before another recovery scan.
    await expect(attachManagedAgentRoot(f.ctx, f.agent, f.options)).rejects.toThrow()
  })

  it('joins a cancelled foreground tool body before a stopped cut and never starts its next model', async () => {
    const f = await fixture(), entered = barrier(), aborted = barrier(), release = barrier()
    f.ctx.tools.register(defineTool({ name: 'owned', description: 'owned generated tool', parameters: {},
      output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
      async execute(_args, exec) {
        entered.resolve()
        exec.signal.addEventListener('abort', () =>{  aborted.resolve() }, { once: true })
        await aborted.promise; await release.promise
        return 'joined cancelled body'
      } }))
    f.adapter.body = async function* () { yield* tool }
    const command = await opened(f); await entered.promise
    const stop = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
    await aborted.promise
    let settled = false; void command.result.then(() => { settled = true }); await Promise.resolve()
    expect(settled).toBe(false); release.resolve()
    expect(await stop).toMatchObject({ result: { state: 'cut', cut: { kind: 'stopped' } } })
    expect(f.adapter.calls).toBe(1)
  })

  it('rejects an unlogged tool invocation even with the same Agent and inherited initiator', async () => {
    const f = await fixture(), entered = barrier(), release = barrier()
    let calls = 0
    f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated', parameters: {},
      output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
      async execute() { calls++; return 'must not run' } }))
    f.ctx.on('agent/pre-step', async (_payload, next) => { entered.resolve(); await release.promise; return next() })
    const command = await opened(f); await entered.promise
    await f.ctx.agents.withInitiator(f.agent, () => f.ctx.tools.execute({ agent: f.agent, signal: new AbortController().signal,
      calls: [{ type: 'tool-call', id: brandString<ToolCallId>('unlogged'), name: 'owned', arguments: '{}' }] }))
    release.resolve()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(calls).toBe(0)
  })

  it('keeps another ordinary Agent outside the managed root without consuming its permits', async () => {
    const f = await fixture()
    const owner = await f.ctx.agents.create({ sessionId: brandString<SessionId>('ordinary'),
      agentOptions: { provider: 'generated', model: 'fixture' } })
    onTestFinished(() => owner.dispose())
    owner.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'ordinary' }], source: { kind: 'user' } }))
    await owner.agent.whenIdle()
    expect(f.permits).toEqual([]); expect(f.adapter.calls).toBe(1)
    expect(await (await opened(f)).result).toMatchObject({ state: 'cut' })
    expect(f.permits).toHaveLength(1)
  })

  it('joins actual first-next after another guard throws post-start, retaining the failed outcome', async () => {
    const f = await fixture(), entered = barrier(), aborted = barrier(), release = barrier()
    f.adapter.body = async function* (options) {
      entered.resolve()
      options.signal!.addEventListener('abort', () =>{  aborted.resolve() }, { once: true })
      if (options.signal!.aborted) aborted.resolve()
      await aborted.promise; await release.promise
      throw new Error('started work joined')
    }
    f.ctx.on('llm/dispatch-admission', (_options, install) =>{  install({
      run(start) { start(); throw new Error('after actual starter') },
    }) })
    const command = await opened(f); await entered.promise; await aborted.promise
    let settled = false; void command.result.then(() => { settled = true }); await Promise.resolve()
    expect(settled).toBe(false); expect(f.adapter.calls).toBe(1)
    release.resolve()
    expect(await command.result).toMatchObject({ state: 'cut' })
    // A completion cut records the failed foreground operation; it is not success or zero-effect evidence.
    expect(f.agent.session.snapshotEvents().some(event => event.type === 'managed-command/record'
      && event.data.op === 'settled' && event.data.result === 'failed')).toBe(true)
  })

})
