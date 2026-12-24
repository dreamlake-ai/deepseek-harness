import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import * as ToolJobs from '@deepseek-ai/dsh-tool-jobs'
import { JobRegistry, type JobSpec, type JobOutcome } from '@deepseek-ai/dsh-jobs'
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
  return { ctx, agent, owner, adapter, root, jobsFiber, options, message, request, permits, offered,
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

describe('managed Agent root jobs with actual owning JSONL', () => {
  it.each(['none', 'zstd'] as const)('joins, reserves exact delivery, cuts and normally reopens %s data', async (compression) => {
    const f = await fixture(compression), job = await installJob(f)
    const command = await opened(f); await job.entered.promise
    job.done.resolve({ status: 'completed', result: 'generated job result' })
    expect(await command.result).toMatchObject({ state: 'cut', durable: true, cut: { operations: 4 } })
    expect(f.permits.map(p => p.effect)).toEqual(['model', 'tool', 'job', 'model'])
    const rows = f.agent.session.snapshotEvents(), result = rows.find(e => e.type === 'tool/result')
    if (!result || result.type !== 'tool/result') throw new Error('missing actual result')
    const records = rows.filter(e => e.type === 'managed-command/record').map(e => e.data)
    const admittedJob = records.find(r => r.op === 'admitted' && r.subject.kind === 'job')
    const delivery = records.find(r => r.op === 'admitted' && r.cause.kind === 'operation')
    expect(delivery).toMatchObject({ subject: { kind: 'delivery', messageId: result.data.message.id } })
    if (!admittedJob || admittedJob.op !== 'admitted' || !delivery) throw new Error('missing ledger operations')
    expect(records.indexOf(delivery)).toBeLessThan(records.findIndex(r => r.op === 'settled' && r.operationId === admittedJob.operationId))
    await f.handle.dispose(); await f.owner.dispose()
    const owner = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
    onTestFinished(() => owner.dispose())
    const recovery = await createSessionCommandJournal(owner.agent.session, f.ctx.sessionPersistence)
    expect(recovery).toMatchObject({ status: 'ready', prior: { state: 'cut', cut: { operations: 4 } } })
  })

  it('withholds the job starter until its separate exact permit is answered', async () => {
    const f = await fixture(); f.manualJob(); const job = await installJob(f)
    const command = await opened(f)
    while (!f.permits.some(p => p.effect === 'job')) await tick()
    expect(job.runs).toBe(0); expect(f.ctx.jobs.list(f.agent.id)).toEqual([])
    expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record'
      && e.data.op === 'admitted' && e.data.cause.kind === 'operation' && e.data.subject.kind === 'delivery')).toBe(true)
    const permit = f.permits.find(p => p.effect === 'job')!
    expect(f.handle.answerPermit({ ...permit, allow: true })).toBe(true)
    expect(f.handle.answerPermit({ ...permit, allow: true })).toBe(false)
    await job.entered.promise; job.done.resolve({ status: 'completed' })
    expect(await command.result).toMatchObject({ state: 'cut' }); expect(job.runs).toBe(1)
  })

  it('refused job permission yields no producer and no successful cut', async () => {
    const f = await fixture(); f.manualJob(); const job = await installJob(f)
    const command = await opened(f)
    while (!f.permits.some(p => p.effect === 'job')) await tick()
    f.handle.answerPermit({ ...f.permits.find(p => p.effect === 'job')!, allow: false })
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(job.runs).toBe(0)
  })

  it.each(['hold', 'reject'] as const)('%s owning ACK before job permit cannot run the producer early', async (mode) => {
    const f = await fixture('none', false), entered = barrier(), release = barrier()
    const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
      const view = original(session)!
      return { ...view, async acknowledge() {
        if (session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'admitted' && e.data.subject.kind === 'job')) {
          entered.resolve(); await release.promise
          if (mode === 'reject') throw new Error('generated durable ACK rejection')
        }
        return view.acknowledge()
      } }
    })
    f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
    const job = await installJob(f), command = await opened(f); await entered.promise
    expect(job.runs).toBe(0); expect(f.permits.some(p => p.effect === 'job')).toBe(false)
    release.resolve()
    if (mode === 'hold') { await job.entered.promise; job.done.resolve({ status: 'completed' }) }
    expect(await command.result).toMatchObject({ state: mode === 'hold' ? 'cut' : 'unresolved' })
    expect(job.runs).toBe(mode === 'hold' ? 1 : 0)
  })

  it('joins raw work even after the foreground tool returns and the Agent becomes idle', async () => {
    const f = await fixture(), job = await installJob(f, undefined, false)
    const command = await opened(f); await job.entered.promise; await f.agent.whenIdle()
    let finished = false; void command.result.then(() => { finished = true }); await tick()
    expect(finished).toBe(false); expect(f.ctx.jobs.list(f.agent.id)[0]?.status).toBe('running')
    job.done.resolve({ status: 'completed' })
    expect(await command.result).toMatchObject({ state: 'cut' })
  })

  it.each(['none', 'zstd'] as const)('stop joins raw work and cuts only the pre-admitted committed result in %s', async (compression) => {
    const f = await fixture(compression), done = Promise.withResolvers<JobOutcome>(), entered = barrier(), cancelled = barrier()
    await installJob(f, () => { entered.resolve(); return { done: done.promise, cancel() { cancelled.resolve() } } })
    const command = await opened(f); await entered.promise
    const stop = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
    await cancelled.promise; let finished = false; void command.result.then(() => { finished = true }); await tick()
    expect(finished).toBe(false); done.resolve({ status: 'killed' })
    expect(await stop).toMatchObject({ result: { state: 'cut', durable: true, cut: { kind: 'stopped' } } })
    const rows = f.agent.session.snapshotEvents(), result = rows.find(e => e.type === 'tool/result')
    if (!result || result.type !== 'tool/result') throw new Error('missing stop result')
    expect(result.data.message.isError).toBe(true)
    const delivery = rows.find(e => e.type === 'managed-command/record' && e.data.op === 'admitted' && e.data.cause.kind === 'operation')
    expect(delivery).toMatchObject({ data: { subject: { messageId: result.data.message.id } } })
    expect(rows.indexOf(delivery!)).toBeLessThan(rows.findIndex(e => e.type === 'managed-command/record' && e.data.op === 'stopping'))
    await f.handle.dispose(); await f.owner.dispose()
    const reopened = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
    onTestFinished(() => reopened.dispose())
    expect(await createSessionCommandJournal(reopened.agent.session, f.ctx.sessionPersistence)).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
  })

  it('a terminal registry projection after throwing cancel cannot release the raw join', async () => {
    const f = await fixture(), done = Promise.withResolvers<JobOutcome>(), entered = barrier()
    await installJob(f, () => { entered.resolve(); return { done: done.promise, cancel() { throw new Error('cannot stop raw work') } } }, false)
    const command = await opened(f); await entered.promise; await f.agent.whenIdle()
    // Actual provider teardown force-fails the projection; it does not join raw work.
    const disposal = f.jobsFiber.dispose()
    let finished = false; void command.result.then(() => { finished = true }); await tick(); expect(finished).toBe(false)
    done.resolve({ status: 'completed' })
    expect(await command.result).toMatchObject({ state: 'unresolved' }); await disposal
  })

  it('a starter that effects then throws remains unknown, not a zero-effect completion', async () => {
    const f = await fixture(); let effects = 0
    await installJob(f, () => { effects++; throw new Error('effect before hooks') })
    expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' }); expect(effects).toBe(1)
  })

  it('current authority lost while job permission awaits refuses startup and keeps unresolved ownership', async () => {
    const f = await fixture(); f.manualJob(); const job = await installJob(f), command = await opened(f)
    while (!f.permits.some(p => p.effect === 'job')) await tick()
    f.handle.answerPermit({ ...f.permits.find(p => p.effect === 'job')!, allow: true }); f.deny()
    expect(await command.result).toMatchObject({ state: 'unresolved' }); expect(job.runs).toBe(0)
  })

  it.each(['owned', 'omitted'] as const)('synchronous %s producer bypass inside the managed tool has no job effect', async (ownership) => {
    const f = await fixture(); let effects = 0
    f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated old producer', parameters: {},
      output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
      async execute() { f.ctx.jobs.start({ kind: 'bash', label: 'unconverted',
        ...ownership === 'owned' ? { owner: f.agent.id } : {},
        run() { effects++; return { done: Promise.resolve({ status: 'completed' }), cancel() {} } } }); return 'must not succeed' } }))
    f.adapter.body = async function* (_options, call) { yield* call === 1 ? tool : text }
    await (await opened(f)).result
    expect(effects).toBe(0); expect(f.permits.some(p => p.effect === 'job')).toBe(false)
  })
  it('refuses attachment to a composed provider without the admission capability', async () => {
    const f = await fixture('none', false)
    vi.spyOn(f.ctx.jobs, 'attachAdmission').mockImplementation(JobRegistry.prototype.attachAdmission)
    await expect(attachManagedAgentRoot(f.ctx, f.agent, f.options)).rejects.toMatchObject({ code: 'JOB_ADMISSION_UNAVAILABLE' })
    expect(f.adapter.calls).toBe(0); expect(f.permits).toEqual([])
    // Failed attachment left the ordinary provider usable and no managed registration.
    const id = f.ctx.jobs.start({ kind: 'bash', label: 'ordinary after refusal', owner: f.agent.id,
      run: () => ({ done: Promise.resolve({ status: 'completed' }), cancel() {} }) })
    expect((await f.ctx.jobs.wait(id, 1000, f.agent.id)).status).toBe('completed')
  })

})


it.each(['hold', 'reject', 'late-mutation'] as const)('requires exact final result ACK: %s', async (mode) => {
  const f = await fixture('none', false), entered = barrier(), release = barrier()
  const original = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
  let blocked = false
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation((session) => {
    const view = original(session)!
    return { ...view, async acknowledge() {
      if (!blocked && session.snapshotEvents().some(e => e.type === 'tool/result')
        && session.snapshotEvents().filter(e => e.type === 'turn/end').length > 1) {
        blocked = true; entered.resolve(); await release.promise
        if (mode === 'reject') throw new Error('generated final result ACK failure')
        const ack = await view.acknowledge()
        if (mode === 'late-mutation') session.append('session/end-seed', {})
        return ack
      }
      return view.acknowledge()
    } }
  })
  f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
  const job = await installJob(f), command = await opened(f); await job.entered.promise
  job.done.resolve({ status: 'completed' }); await entered.promise
  let settled = false; void command.result.then(() => { settled = true }); await tick()
  expect(settled).toBe(false)
  expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
  release.resolve()
  expect(await command.result).toMatchObject({ state: mode === 'hold' ? 'cut' : 'unresolved' })
})

it('duplicate result reservations poison before the tool or job starter', async () => {
  const f = await fixture(), job = await installJob(f); let duplicate = false
  f.ctx.on('tools/result-reserved', (r) => {
    if (duplicate) return
    duplicate = true; f.ctx.emit('tools/result-reserved', r)
  })
  expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' })
  expect(job.runs).toBe(0); expect(f.permits.some(p => p.effect === 'job')).toBe(false)
})

it('an unrelated Session reservation cannot replace the owned result identity', async () => {
  const f = await fixture(), job = await installJob(f)
  const other = await f.ctx.agentLoop.create(brandString<SessionId>('unrelated-reservation'), { provider: 'generated', model: 'fixture' })
  let injected = false
  f.ctx.on('tools/result-reserved', (r) => {
    if (injected) return
    injected = true; f.ctx.emit('tools/result-reserved', { ...r, session: other.session })
  })
  const command = await opened(f); await job.entered.promise; job.done.resolve({ status: 'completed' })
  expect(await command.result).toMatchObject({ state: 'cut' })
})
