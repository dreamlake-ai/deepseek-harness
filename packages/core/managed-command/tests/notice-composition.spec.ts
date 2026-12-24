import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import * as ToolJobs from '@deepseek-ai/dsh-tool-jobs'
import type { JobCompletionController, JobSpec, JobOutcome } from '@deepseek-ai/dsh-jobs'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { attachManagedAgentRoot, createSessionCommandJournal, parseOpenCommandRequest, parseStopCommandRequest } from '../src/index.ts'
import type { ManagedAgentHandle, PermitIdentity } from '../src/index.ts'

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
  const jobsFiber = await ctx.plugin(LocalJobRegistry, {})
  let completion: JobCompletionController | undefined
  const attachController = ctx.jobs.attachController.bind(ctx.jobs)
  vi.spyOn(ctx.jobs, 'attachController').mockImplementation((name, port) => { completion = port; return attachController(name, port) })
  await ctx.plugin(ToolJobs, {})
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
  let jobAnswer = true
  const offered = barrier()
  const options = { clock, assertCurrent: () => { if (!allowed) throw new Error('authority lost') },
    authority: { publish(request: PermitIdentity) {
      permits.push(request); offered.resolve()
      if (answer && (request.effect !== 'job' || jobAnswer)) handle!.answerPermit({ ...request, allow: true })
    } } }
  if (attach) handle = await attachManagedAgentRoot(ctx, agent, options)
  onTestFinished(async () => {
    vi.restoreAllMocks(); await handle?.dispose(); await owner.dispose()
    await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true })
  })
  const message = createUserMessage({ content: [{ type: 'text', text: 'owned prompt' }], source: { kind: 'user' } })
  const request = parseOpenCommandRequest({ ref: { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' },
    messageId: message.id, deadlineAt: Date.now() + 30000 })
  return { ctx, agent, owner, adapter, root, jobsFiber, options,
    get completion() { return completion! }, message, request, permits, offered,
    get handle() { return handle! }, set handle(value: ManagedAgentHandle) { handle = value },
    deny: () => { allowed = false }, manual: () => { answer = false }, manualJob: () => { jobAnswer = false } }
}
async function opened(f: Awaited<ReturnType<typeof fixture>>) {
  const result = await f.handle.open(f.request, f.message)
  if (!result.opened) throw new Error(result.code)
  return result.command
}


async function installJob(f: Awaited<ReturnType<typeof fixture>>, run?: JobSpec['run'], collect = true) {
  const entered = barrier(), done = Promise.withResolvers<JobOutcome>()
  let runs = 0, cancels = 0
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated foreground job collector', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) {
      const id = await f.ctx.jobs.startAdmitted({ kind: 'bash', label: 'generated', owner: f.agent.id,
        toolCall: { callId: exec.callId, rootCallId: exec.rootCallId }, run: run ?? (() => {
          runs++; entered.resolve()
          return { done: done.promise, cancel() { cancels++; done.resolve({ status: 'killed' }) } }
        }) }, exec.signal)
      if (!collect) return 'tool returned without waiting for resources'
      await f.ctx.jobs.wait(id, 10000, f.agent.id, exec.signal)
      f.ctx.jobs.trackCollection(id, f.agent, { callId: exec.callId, rootCallId: exec.rootCallId })
      return f.ctx.jobs.read(id, f.agent.id).result ?? 'joined result without text'
    } }))
  f.adapter.body = async function* (_options, call) { yield* call === 1 ? tool : text }
  onTestFinished(() => done.resolve({ status: 'completed' }))
  return { done, entered, get runs() { return runs }, get cancels() { return cancels } }
}
async function tick() { await new Promise<void>(resolve => setImmediate(resolve)) }

describe('joined root completion controller with actual Agent and JSONL', () => {
  it.each(['none', 'zstd'] as const)('publishes the preissued notice, attributes a second turn, cuts and restores %s', async (compression) => {
    const f = await fixture(compression), job = await installJob(f, undefined, false)
    const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
    expect(f.adapter.calls).toBe(2)
    job.done.resolve({ status: 'completed', result: 'background output' })
    expect(await command.result).toMatchObject({ state: 'cut', durable: true, cut: { operations: 4 } })
    expect(f.adapter.calls).toBe(3)
    const rows = f.agent.session.snapshotEvents()
    const notice = rows.find(e => e.type === 'user/message' && e.data.source.kind === 'tool-jobs')
    expect(notice).toBeDefined()
    const admitted = rows.filter(e => e.type === 'managed-command/record' && e.data.op === 'admitted')
    expect(admitted).toHaveLength(4)
    expect(admitted[3]).toMatchObject({ data: { subject: { kind: 'delivery', messageId: notice?.type === 'user/message' ? notice.data.id : '' } } })
    const starts = rows.filter(e => e.type === 'managed-command/record' && e.data.op === 'turn-started')
    expect(starts).toHaveLength(2)
    expect(starts[1]).toMatchObject({ data: { messageId: notice?.type === 'user/message' ? notice.data.id : '' } })
    await f.handle.dispose(); await f.owner.dispose()
    const restored = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
    onTestFinished(() => restored.dispose())
    expect(await createSessionCommandJournal(restored.agent.session, f.ctx.sessionPersistence)).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
  })

  it.each(['none', 'zstd'] as const)('stop before publication accounts the never-entered notice after raw join in %s', async (compression) => {
    const f = await fixture(compression), entered = barrier(), cancel = barrier(), done = Promise.withResolvers<JobOutcome>()
    await installJob(f, () => { entered.resolve(); return { done: done.promise, cancel() { cancel.resolve() } } }, false)
    const command = await opened(f); await entered.promise; await f.agent.whenIdle()
    const stopped = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
    await cancel.promise
    let closed = false; void stopped.then(() => { closed = true }); await tick(); expect(closed).toBe(false)
    done.resolve({ status: 'killed' })
    expect(await stopped).toMatchObject({ result: { state: 'cut', durable: true, cut: { kind: 'stopped' } } })
    expect(await command.result).toMatchObject({ state: 'cut' })
    expect(f.adapter.calls).toBe(2)
    expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-jobs')).toEqual([])
  })

  it('insertion then callback throw is unknown and cannot send a second notice', async () => {
    const f = await fixture(), job = await installJob(f, undefined, false)
    const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
    const original = f.agent.followup.bind(f.agent); let attempts = 0
    vi.spyOn(f.agent, 'followup').mockImplementation((message) => { attempts++; original(message); throw new Error('lost insertion return') })
    job.done.resolve({ status: 'completed' })
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(attempts).toBe(1)
  })

  it('authority lost before completion dispatches no notice', async () => {
    const f = await fixture(), job = await installJob(f, undefined, false)
    const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
    f.deny(); job.done.resolve({ status: 'completed' })
    expect(await command.result).toMatchObject({ state: 'unresolved' })
    expect(f.adapter.calls).toBe(2)
  })
})

it.each(['reject', 'closed', 'forged'] as const)('controller %s resolves unknown without hanging or cutting', async (mode) => {
  const f = await fixture(), job = await installJob(f, undefined, false)
  const enqueue = f.completion.enqueue.bind(f.completion)
  let publications = 0
  const followup = f.agent.followup.bind(f.agent)
  vi.spyOn(f.agent, 'followup').mockImplementation((message) => { if (message.source.kind === 'tool-jobs') publications++; followup(message) })
  if (mode === 'reject') vi.spyOn(f.completion, 'enqueue').mockRejectedValue(new Error('controller rejected completion'))
  if (mode === 'forged') vi.spyOn(f.completion, 'enqueue').mockImplementation(async request => ({ ...await enqueue(request) }))
  const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
  if (mode === 'closed') await f.completion.close()
  job.done.resolve({ status: 'completed' })
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(publications).toBe(mode === 'forged' ? 1 : 0)
  expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
})

it('a stop after insertion but before the queued wake cannot manufacture an attributed turn', async () => {
  const f = await fixture(), job = await installJob(f, undefined, false)
  const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
  const original = f.agent.followup.bind(f.agent)
  let stopped: ReturnType<ManagedAgentHandle['stop']> | undefined
  vi.spyOn(f.agent, 'followup').mockImplementation((message) => {
    original(message)
    stopped = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'queued-stop', cause: 'user-cancel' }))
  })
  job.done.resolve({ status: 'completed' })
  const result = await command.result
  expect(result.state).toBe('unresolved')
  await stopped
  expect(f.adapter.calls).toBe(2)
})

it.each(['hold', 'reject'] as const)('completion insertion %s ACK does not release the command early', async (mode) => {
  const f = await fixture('none', false), entered = barrier(), release = barrier()
  const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
  let held = false
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
    const writer = original(session)!
    return { ...writer, async acknowledge() {
      if (!held && session.snapshotEvents().some(e => e.type === 'agent/inbox/spliced' && e.data.inserted.some(m => m.source.kind === 'tool-jobs'))) {
        held = true; entered.resolve(); await release.promise
        if (mode === 'reject') throw new Error('completion insertion fsync rejected')
      }
      return writer.acknowledge()
    } }
  })
  f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
  const job = await installJob(f, undefined, false), command = await opened(f)
  await job.entered.promise; await f.agent.whenIdle(); job.done.resolve({ status: 'completed' }); await entered.promise
  let done = false; void command.result.then(() => { done = true }); await tick(); expect(done).toBe(false)
  release.resolve()
  expect(await command.result).toMatchObject({ state: mode === 'hold' ? 'cut' : 'unresolved' })
})

function callChunks(name: string, callId: string, args: object): StreamChunk[] {
  const id = brandString<ToolCallId>(callId), argumentsText = JSON.stringify(args)
  return [{ type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id, name, argumentsDelta: argumentsText },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id, name, arguments: argumentsText } },
    { type: 'finish', reason: { kind: 'tool-calls' } }]
}

it('actual job_output collection returns before its result receipt and suppresses the notice durably', async () => {
  const f = await fixture(), job = await installJob(f, undefined, false), waiting = barrier()
  const wait = f.ctx.jobs.wait.bind(f.ctx.jobs)
  vi.spyOn(f.ctx.jobs, 'wait').mockImplementation((...args) => { const promise = wait(...args); waiting.resolve(); return promise })
  f.adapter.body = async function* (_options, call) {
    if (call === 1) yield* tool
    else if (call === 2) yield* callChunks('job_output', 'collector', { job_id: f.ctx.jobs.list(f.agent.id)[0]!.id, wait: true })
    else yield* text
  }
  const command = await opened(f); await waiting.promise
  job.done.resolve({ status: 'completed', result: 'collected output' })
  expect(await command.result).toMatchObject({ state: 'cut', durable: true })
  const rows = f.agent.session.snapshotEvents()
  expect(rows.filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-jobs')).toEqual([])
  expect(rows.find(e => e.type === 'tool/result' && e.data.message.toolCallId === 'collector')).toMatchObject({ data: { message: { isError: false } } })
})

it('multiple preissued completions remain individually attributed', async () => {
  const f = await fixture(), done = Promise.withResolvers<JobOutcome>(), entered = barrier()
  let count = 0
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'two generated jobs', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) {
      for (let i = 0; i < 2; i++) await f.ctx.jobs.startAdmitted({ kind: 'bash', label: 'generated', owner: f.agent.id,
        toolCall: { callId: exec.callId, rootCallId: exec.rootCallId }, run() { count++; return { done: done.promise, cancel() { done.resolve({ status: 'killed' }) } } } }, exec.signal)
      entered.resolve(); return 'two owned jobs'
    } }))
  f.adapter.body = async function* (_options, call) { yield* call === 1 ? tool : text }
  const command = await opened(f); await entered.promise; await f.agent.whenIdle()
  done.resolve({ status: 'completed' })
  expect(await command.result).toMatchObject({ state: 'cut', durable: true, cut: { operations: 7 } })
  expect(count).toBe(2)
  const notices = f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-jobs')
  expect(notices).toHaveLength(2)
  expect(new Set(notices.map(e => e.type === 'user/message' ? e.data.id : ''))).toHaveLength(2)
})

it.each(['complete', 'dispose'] as const)('a held controller after a valid receipt retains %s ownership', async (mode) => {
  const f = await fixture(), job = await installJob(f, undefined, false), entered = barrier(), release = barrier()
  const enqueue = f.completion.enqueue.bind(f.completion)
  vi.spyOn(f.completion, 'enqueue').mockImplementation(async (request) => {
    const receipt = await enqueue(request); entered.resolve(); await release.promise; return receipt
  })
  const command = await opened(f); await job.entered.promise; await f.agent.whenIdle(); job.done.resolve({ status: 'completed' })
  await entered.promise
  let finished = false; void command.result.then(() => { finished = true })
  let disposed = false
  const disposal = mode === 'dispose' ? f.handle.dispose().then(() => { disposed = true }) : undefined
  await tick(); expect(finished).toBe(false); expect(disposed).toBe(false)
  expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
  release.resolve()
  expect(await command.result).toMatchObject({ state: mode === 'complete' ? 'cut' : 'unresolved' })
  await disposal
})
