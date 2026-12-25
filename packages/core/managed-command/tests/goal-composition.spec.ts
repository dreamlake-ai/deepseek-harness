import { expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import GoalService from '@deepseek-ai/dsh-goal'
import type { GoalDriver as GoalDriverPort, GoalDriverRegistration, GoalAdmission } from '@deepseek-ai/dsh-goal'
import * as GoalDriver from '@deepseek-ai/dsh-goal-round-driver'
import * as GoalTools from '@deepseek-ai/dsh-tool-goal'
import type { JobOutcome } from '@deepseek-ai/dsh-jobs'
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
  await ctx.plugin(GoalService, {})
  let driver: GoalDriverPort | undefined, driverRegistration: GoalDriverRegistration | undefined, admission: GoalAdmission | undefined
  const attachDriver = ctx.goals.attachDriver.bind(ctx.goals)
  vi.spyOn(ctx.goals, 'attachDriver').mockImplementation((agent, port) => {
    driver = port; driverRegistration = attachDriver(agent, port); return driverRegistration
  })
  const attachAdmission = ctx.goals.attachAdmission.bind(ctx.goals)
  vi.spyOn(ctx.goals, 'attachAdmission').mockImplementation((agent, port) => { admission = port; return attachAdmission(agent, port) })
  await ctx.plugin(GoalDriver)
  await ctx.plugin(GoalTools, {})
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
    message, request, permits, offered,
    get driver() { return driver! }, get driverRegistration() { return driverRegistration! }, get admission() { return admission! },
    get handle() { return handle! }, set handle(value: ManagedAgentHandle) { handle = value },
    deny: () => { allowed = false }, manual: () => { answer = false }, manualJob: () => { jobAnswer = false } }
}
async function opened(f: Awaited<ReturnType<typeof fixture>>) {
  const result = await f.handle.open(f.request, f.message)
  if (!result.opened) throw new Error(result.code)
  return result.command
}


function callTool(name: string, args: object, id: string): StreamChunk[] {
  return [{ type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id: brandString<ToolCallId>(id), name, argumentsDelta: JSON.stringify(args) },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id: brandString<ToolCallId>(id), name, arguments: JSON.stringify(args) } },
    { type: 'finish', reason: { kind: 'tool-calls' } }]
}
function goalModel(f: Awaited<ReturnType<typeof fixture>>) {
  f.adapter.body = async function* (_options, call) {
    if (call === 1) { yield* callTool('create_goal', { objective: 'Complete the generated two-round task', max_goal_rounds: 3 }, 'create'); return }
    const goal = f.ctx.goals.get(f.agent)
    if (goal?.phase === 'active' && goal.roundsStarted >= 2) {
      yield* callTool('update_goal', { action: 'complete', goal_id: goal.id, revision: goal.revision }, 'complete'); return
    }
    yield* text
  }
}
it.each(['none', 'zstd'] as const)('joins two goal rounds and the actual tool wrap-up before cut and restore %s', async (compression) => {
  const f = await fixture(compression); goalModel(f)
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'cut', durable: true })
  expect(f.ctx.goals.get(f.agent)).toMatchObject({ phase: 'complete', activation: 'disarmed', roundsStarted: 2 })
  const rows = f.agent.session.snapshotEvents()
  expect(rows.filter(e => e.type === 'user/message' && e.data.source.kind === 'goal')).toHaveLength(2)
  expect(rows.filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-goal')).toHaveLength(1)
  expect(rows.filter(e => e.type === 'managed-command/record' && e.data.op === 'turn-started')).toHaveLength(3)
  await f.handle.dispose(); await f.owner.dispose()
  const restored = await f.ctx.agents.resume({ resumeSessionId: f.agent.id, agentOptions: { provider: 'generated', model: 'fixture' } })
  onTestFinished(() => restored.dispose())
  expect(await createSessionCommandJournal(restored.agent.session, f.ctx.sessionPersistence)).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
  expect(f.ctx.goals.get(restored.agent)?.activation).toBe('disarmed')
  f.handle = await attachManagedAgentRoot(f.ctx, restored.agent, f.options)
  const message = createUserMessage({ content: [{ type: 'text', text: 'new command after verified cut' }], source: { kind: 'user' } })
  f.adapter.body = async function* () { yield* text }
  const reopened = await f.handle.open(parseOpenCommandRequest({
    ref: { version: 1, commandId: 'next-command', requestId: 'next-request', attemptId: 'next-attempt', launchId: 'next-launch' },
    messageId: message.id, deadlineAt: Date.now() + 30000,
  }), message)
  if (!reopened.opened) throw new Error(reopened.code)
  expect(await reopened.command.result).toMatchObject({ state: 'cut', durable: true })
  await f.handle.dispose()
})

async function tick() { await new Promise<void>(resolve => setImmediate(resolve)) }
function createThenText(f: Awaited<ReturnType<typeof fixture>>) {
  f.adapter.body = async function* (_options, call) {
    yield* call === 1 ? callTool('create_goal', { objective: 'Generated retained goal', max_goal_rounds: 3 }, 'create') : text
  }
}
it.each(['none', 'zstd'] as const)('stop joins the held raw scheduler checkpoint before a truthful cut %s', async (compression) => {
  const f = await fixture(compression), entered = barrier(), release = barrier()
  createThenText(f)
  const flush = f.ctx.sessions.flush.bind(f.ctx.sessions)
  let held = false
  vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (session) => {
    if (!held && f.ctx.goals.get(f.agent)?.activation === 'armed') {
      held = true; entered.resolve(); await release.promise
    }
    return flush(session)
  })
  onTestFinished(release.resolve)
  const command = await opened(f); await entered.promise
  const stopped = f.handle.stop(parseStopCommandRequest({ ref: f.request.ref, stopId: 'stop', cause: 'user-cancel' }))
  let joined = false; void stopped.then(() => { joined = true })
  await tick(); expect(joined).toBe(false); expect(f.driver.settled()).toBe(false)
  expect(f.ctx.goals.get(f.agent)?.activation).toBe('disarmed')
  release.resolve()
  expect(await stopped).toMatchObject({ result: { state: 'cut', durable: true, cut: { kind: 'stopped' } } })
  expect(await command.result).toMatchObject({ state: 'cut' })
  expect(f.driver.settled()).toBe(true)
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'goal')).toEqual([])
})
it('a lost round publication return remains unknown with one exact message', async () => {
  const f = await fixture(); createThenText(f)
  const followup = f.agent.followup.bind(f.agent); let entered = 0
  vi.spyOn(f.agent, 'followup').mockImplementation((message) => {
    followup(message)
    if (message.source.kind === 'goal') { entered++; throw new Error('lost goal insertion reply') }
  })
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(entered).toBe(1)
  expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
})
it('late mutation authority loss commits no goal and never falls back', async () => {
  const f = await fixture(); createThenText(f)
  const create = f.ctx.goals.create.bind(f.ctx.goals)
  vi.spyOn(f.ctx.goals, 'create').mockImplementation((agent, request) => { f.deny(); return create(agent, request) })
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'goal/change')).toEqual([])
})
it('an unattributed host mutation refuses before append while the root model is held', async () => {
  const f = await fixture(), release = barrier()
  f.adapter.body = async function* () { await release.promise; yield* text }
  onTestFinished(release.resolve)
  const command = await opened(f); await f.adapter.entered.promise
  expect(() => f.ctx.goals.create(f.agent, { objective: 'unattributed' })).toThrow()
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'goal/change')).toEqual([])
  release.resolve(); expect(await command.result).toMatchObject({ state: 'unresolved' })
})
it('driver replacement after a held checkpoint cannot queue another round', async () => {
  const f = await fixture(), entered = barrier(), release = barrier(); createThenText(f)
  const flush = f.ctx.sessions.flush.bind(f.ctx.sessions); let held = false
  vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (session) => {
    if (!held && f.ctx.goals.get(f.agent)?.activation === 'armed') { held = true; entered.resolve(); await release.promise }
    return flush(session)
  })
  onTestFinished(release.resolve)
  const command = await opened(f); await entered.promise
  f.driverRegistration.dispose(); release.resolve()
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'goal')).toEqual([])
})
it('a held wrap-up ACK prevents publication and cut until the owning writer completes', async () => {
  const f = await fixture('none', false), entered = barrier(), release = barrier(); goalModel(f)
  const writer = f.ctx.sessionPersistence.durableLog(f.agent.session)!
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue(writer)
  const acknowledge = writer.acknowledge.bind(writer); let held = false
  vi.spyOn(writer, 'acknowledge').mockImplementation(async () => {
    if (!held && f.ctx.goals.get(f.agent)?.phase === 'complete') { held = true; entered.resolve(); await release.promise }
    return acknowledge()
  })
  onTestFinished(release.resolve)
  f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
  const command = await opened(f); await entered.promise
  let done = false; void command.result.then(() => { done = true }); await tick()
  expect(done).toBe(false)
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-goal')).toEqual([])
  release.resolve(); expect(await command.result).toMatchObject({ state: 'cut', durable: true })
})
it('rejected wrap-up ACK is unresolved and publishes no replacement input', async () => {
  const f = await fixture('none', false); goalModel(f)
  const writer = f.ctx.sessionPersistence.durableLog(f.agent.session)!
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue(writer)
  const acknowledge = writer.acknowledge.bind(writer)
  vi.spyOn(writer, 'acknowledge').mockImplementation(async () => {
    if (f.ctx.goals.get(f.agent)?.phase === 'complete') throw new Error('generated fsync refusal')
    return acknowledge()
  })
  f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-goal')).toEqual([])
})

it('a later parallel tool cannot borrow a completed tool mutation identity', async () => {
  const f = await fixture(), firstResult = barrier()
  f.ctx.on('session/event', (session, event) => {
    if (session === f.agent.session && event.type === 'tool/result' && event.data.message.toolCallId === 'create') firstResult.resolve()
  })
  onTestFinished(firstResult.resolve)
  let entered = false
  f.ctx.tools.register(defineTool({ name: 'late', description: 'generated overlapping mutation', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute() {
      await firstResult.promise
      const goal = f.ctx.goals.get(f.agent)!
      entered = true
      return f.ctx.goals.fromTool(f.agent, { callId: brandString<ToolCallId>('create'), rootCallId: brandString<ToolCallId>('create') },
        () => f.ctx.goals.edit(f.agent, goal, { objective: 'borrowed call' })).objective
    } }))
  f.adapter.body = async function* (_options, call) {
    if (call !== 1) { yield* text; return }
    const create = callTool('create_goal', { objective: 'original', max_goal_rounds: 2 }, 'create')
    yield* create.slice(0, -1)
    for (const chunk of callTool('late', {}, 'late')) {
      if ('index' in chunk) yield { ...chunk, index: 1 }
      else yield chunk
    }
  }
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'unresolved' })
  expect(entered).toBe(true)
  expect(f.ctx.goals.get(f.agent)?.objective).toBe('original')
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'goal/change')).toHaveLength(1)
})
it('goal rounds coexist with a joined background job notice without stealing either delivery', async () => {
  const f = await fixture()
  const ToolJobs = await import('@deepseek-ai/dsh-tool-jobs')
  await f.ctx.plugin(ToolJobs, {})
  const done = Promise.withResolvers<JobOutcome>(); onTestFinished(() => done.resolve({ status: 'killed' }))
  f.ctx.tools.register(defineTool({ name: 'background', description: 'generated background successor', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) {
      await f.ctx.jobs.startAdmitted({ kind: 'bash', label: 'generated', owner: f.agent.id,
        toolCall: { callId: exec.callId, rootCallId: exec.rootCallId },
        run: () => ({ done: done.promise, cancel() { done.resolve({ status: 'killed' }) } }) }, exec.signal)
      return 'background retained'
    } }))
  f.adapter.body = async function* (_options, call) {
    if (call === 1) { yield* callTool('create_goal', { objective: 'mixed successors', max_goal_rounds: 3 }, 'create'); return }
    if (call === 2) { yield* callTool('background', {}, 'job'); return }
    const goal = f.ctx.goals.get(f.agent)!
    if (goal.roundsStarted >= 1) done.resolve({ status: 'completed', result: 'background joined' })
    if (goal.phase === 'active' && goal.roundsStarted >= 2) {
      yield* callTool('update_goal', { action: 'complete', goal_id: goal.id, revision: goal.revision }, 'complete'); return
    }
    yield* text
  }
  const command = await opened(f)
  expect(await command.result).toMatchObject({ state: 'cut', durable: true })
  const rows = f.agent.session.snapshotEvents()
  expect(rows.filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-jobs')).toHaveLength(1)
  expect(rows.filter(e => e.type === 'user/message' && e.data.source.kind === 'tool-goal')).toHaveLength(1)
})
