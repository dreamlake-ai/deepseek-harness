import { expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import Subagents from '@deepseek-ai/dsh-subagent'
import * as Spawn from '@deepseek-ai/dsh-subagent-spawn-in-process'
import * as ToolSubagent from '@deepseek-ai/dsh-tool-subagent'
import * as ToolControl from '@deepseek-ai/dsh-tool-subagent-control'
import { mountWorkingDirectoryFixture } from '../../../subagent/subagent/tests/working-directory-fixture.ts'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import GoalService from '@deepseek-ai/dsh-goal'
import * as GoalDriver from '@deepseek-ai/dsh-goal-round-driver'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { attachManagedAgentRoot, parseOpenCommandRequest, parseStopCommandRequest } from '../src/index.ts'
import type { ManagedAgentHandle, PermitIdentity } from '../src/index.ts'

function barrier() {
  let resolve = () => {}
  const promise = new Promise<void>((done) => { resolve = done })
  return { promise, resolve }
}
const clock = { wallNow: Date.now, monotonicNow: () => performance.now(), schedule: (ms: number, callback: () => void) => {
  const timer = setTimeout(callback, ms); return () => { clearTimeout(timer) }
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
async function fixture(compression: 'none' | 'zstd' = 'none', attach = true, bookkeeping = false) {
  const root = await mkdtemp(join(tmpdir(), 'dsh-managed-agent-'))
  const ctx = new Context(), adapter = new Adapter()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root, compression })
  await ctx.plugin(AgentLoop, {})
  if (bookkeeping) { await ctx.plugin(LocalJobRegistry, {}); await ctx.plugin(GoalService, {}); await ctx.plugin(GoalDriver) }
  ctx.llm.registerAdapter(['generated'], adapter)
  await mountWorkingDirectoryFixture(ctx)
  await ctx.plugin(Subagents)
  await ctx.plugin(Spawn, { providerName: 'spawn' })
  await ctx.plugin(ToolSubagent, { provider: 'spawn', maxDepth: 1 })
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
  const options = { children: { runtime: ctx.subagents, participants: { resolve: async () => undefined } }, clock, assertCurrent: () => { if (!allowed) throw new Error('authority lost') },
    authority: { publish(request: PermitIdentity) {
      permits.push(request); offered.resolve()
      if (answer) handle!.answerPermit({ ...request, allow: true })
    } } }
  onTestFinished(async () => {
    await handle?.dispose(); await owner.dispose(); await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true })
  })
  if (attach) handle = await attachManagedAgentRoot(ctx, agent, options)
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

it('accounts normal delegation, child model/tool and the later parent return in one command', async () => {
  const f = await fixture()
  let prepared = 0
  f.ctx.on('agent/pre-step', async (_payload, next) => {
    const decision = await next()
    if (decision.kind !== 'enter') return decision
    prepared++
    return { ...decision, messages: [...decision.messages, createUserMessage({
      content: [{ type: 'text', text: 'generated plugin context' }], source: { kind: 'user' },
    })] }
  })
  const counts = new Map<string, number>()
  let childTools = 0
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated child tool', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) { expect(exec.agent).not.toBe(f.agent); childTools++; return 'child result' } }))
  f.adapter.body = async function* () {
    const owner = f.ctx.agents.currentInitiator()!
    const count = (counts.get(owner.id) ?? 0) + 1; counts.set(owner.id, count)
    if (owner === f.agent && count === 1) {
      const args = JSON.stringify({ description: 'generated direct child', prompt: 'generated child input' })
      yield { type: 'block-start', index: 0, blockType: 'tool-call' }
      yield { type: 'tool-call-delta', index: 0, id: brandString<ToolCallId>('delegate'), name: 'subagent', argumentsDelta: args }
      yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: brandString<ToolCallId>('delegate'), name: 'subagent', arguments: args } }
      yield { type: 'finish', reason: { kind: 'tool-calls' } }
    } else if (owner !== f.agent && count === 1) yield* tool
    else yield* text
  }
  const result = await (await opened(f)).result
  expect(result).toMatchObject({ state: 'cut', durable: true })
  if (result.state !== 'cut') throw new Error('no cut')
  expect(new Set(result.cut.turns.map(turn => turn.sessionId)).size).toBe(2)
  expect(childTools).toBe(1)
  expect(prepared).toBeGreaterThan(2)
  expect(result.cut.turns).toHaveLength(3)
  expect(f.permits.filter(permit => permit.effect === 'activation')).toHaveLength(1)
})


function delegate(): StreamChunk[] {
  const argumentsJson = JSON.stringify({ description: 'generated direct child', prompt: 'generated child input' })
  return [{ type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id: brandString<ToolCallId>('delegate'), name: 'subagent', argumentsDelta: argumentsJson },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id: brandString<ToolCallId>('delegate'), name: 'subagent', arguments: argumentsJson } },
    { type: 'finish', reason: { kind: 'tool-calls' } }]
}
function normalChild(f: Awaited<ReturnType<typeof fixture>>, child: (options: GenerateOptions) => AsyncIterable<StreamChunk>) {
  let rootCalls = 0
  f.adapter.body = async function* (options) {
    if (f.ctx.agents.currentInitiator() !== f.agent) yield* child(options)
    else if (++rootCalls === 1) yield* delegate()
    else yield* text
  }
}

it('root idle cannot cut while the actual child producer is held', async () => {
  const f = await fixture(), childEntered = barrier(), release = barrier(), rootIdle = barrier()
  onTestFinished(() =>{  release.resolve() })
  f.ctx.on('agent/status', ({ agent, status }) => { if (agent === f.agent && status === 'idle') rootIdle.resolve() })
  normalChild(f, async function* () { childEntered.resolve(); await release.promise; yield* text })
  const command = await opened(f)
  let settled = false; void command.result.then(() => { settled = true })
  await childEntered.promise; await rootIdle.promise
  expect(settled).toBe(false)
  expect(f.handle.observe().phase).toBe('open')
  release.resolve()
  expect(await command.result).toMatchObject({ state: 'cut', durable: true })
})

it('stop joins a held actual child and cannot fabricate returned completion', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() =>{  release.resolve() })
  normalChild(f, async function* () { entered.resolve(); await release.promise; yield* text })
  const command = await opened(f); await entered.promise
  let stopped = false
  const pending = f.handle.stop(parseStopCommandRequest({ ref: command.ref, stopId: 'stop', cause: 'user-cancel' })).then((result) => { stopped = true; return result })
  await Promise.resolve(); await Promise.resolve()
  expect(stopped).toBe(false)
  release.resolve()
  expect(await pending).toMatchObject({ result: { state: 'unresolved' } })
  expect(f.agent.session.snapshotEvents().some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
})

it.each(['activation', 'child-model', 'child-tool'] as const)('refuses %s before that producer starts', async (mode) => {
  const f = await fixture()
  let childModels = 0, childTools = 0
  f.options.authority.publish = (permit) => {
    f.permits.push(permit)
    const child = f.ctx.agents.currentInitiator() !== f.agent
    const deny = mode === 'activation' ? permit.effect === 'activation' : child && permit.effect === (mode === 'child-model' ? 'model' : 'tool')
    f.handle.answerPermit({ ...permit, allow: !deny })
  }
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated child tool', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute() { childTools++; return 'generated' } }))
  normalChild(f, async function* () { childModels++; yield* tool })
  expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' })
  expect(childTools).toBe(0)
  if (mode !== 'child-tool') expect(childModels).toBe(0)
  else expect(childModels).toBe(1)
})

it.each(['owner-loss', 'forged-source'] as const)('final child context %s refuses before child model', async (mode) => {
  const f = await fixture()
  let childModels = 0
  normalChild(f, async function* () { childModels++; yield* text })
  f.ctx.on('agent/runtime-context-admission', async ({ agent }, next) => {
    await next()
    if (agent === f.agent) return
    if (mode === 'owner-loss') f.deny()
    else agent.session.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'unregistered generated metadata' }], source: { kind: 'runtime-context' } }), { surfaceOp: 'append' })
  })
  expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' })
  expect(childModels).toBe(0)
})

it('refuses an otherwise real but foreign Subagents service before input', async () => {
  const f = await fixture('none', false), foreign = await fixture()
  f.options.children.runtime = foreign.ctx.subagents
  await expect(attachManagedAgentRoot(f.ctx, f.agent, f.options)).rejects.toBeDefined()
  expect(f.adapter.calls).toBe(0)
  expect(f.agent.inbox.nextTurn).toHaveLength(0)
})


it.each(['job', 'goal'] as const)('refuses child-owned %s bookkeeping before mutation while preserving the root composition', async (kind) => {
  const f = await fixture('none', true, true)
  let childCalls = 0, toolCalls = 0, producerStarts = 0
  f.ctx.tools.register(defineTool({ name: 'owned', description: 'generated child bookkeeping refusal', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) {
      const child = exec.agent!
      expect(child).not.toBe(f.agent); toolCalls++
      if (kind === 'job') {
        await expect(f.ctx.jobs.startAdmitted({ kind: 'bash', label: 'generated', owner: child.id,
          toolCall: { callId: exec.callId, rootCallId: exec.rootCallId },
          run() { producerStarts++; return { done: Promise.resolve({ status: 'completed' as const }), cancel() {} } } }, exec.signal)).rejects.toBeDefined()
      } else {
        expect(() => f.ctx.goals.create(child, { objective: 'unadmitted child goal' })).toThrow()
        expect(f.ctx.goals.get(child)).toBeUndefined()
        expect(child.session.snapshotEvents().some(e => e.type === 'goal/change')).toBe(false)
      }
      return 'refused before effect'
    } }))
  normalChild(f, async function* () { if (++childCalls === 1) yield* tool; else yield* text })
  expect(await (await opened(f)).result).toMatchObject({ state: 'cut', durable: true })
  expect(toolCalls).toBe(1); expect(producerStarts).toBe(0)
})


it('releases child admission when attachment loses authority after registration', async () => {
  const f = await fixture('none', false)
  const attach = f.ctx.subagents.attachAdmission.bind(f.ctx.subagents)
  const registration = vi.spyOn(f.ctx.subagents, 'attachAdmission').mockImplementation((root, admission) => {
    const owned = attach(root, admission)
    f.deny()
    return owned
  })
  await expect(attachManagedAgentRoot(f.ctx, f.agent, f.options)).rejects.toThrow('authority lost')
  registration.mockRestore()
  expect(f.adapter.calls).toBe(0)
  expect(f.agent.inbox.nextTurn).toHaveLength(0)
  f.options.assertCurrent = () => {}
  f.handle = await attachManagedAgentRoot(f.ctx, f.agent, f.options)
  expect(f.handle.observe()).toMatchObject({ poisoned: false, disposed: false })
})


it('keeps unmatched direct context append poisonous rather than trusting its source', async () => {
  const f = await fixture()
  f.ctx.on('agent/pre-step', async ({ agent }, next) => {
    agent.session.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'unowned direct context' }], source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    return next()
  })
  expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' })
  expect(f.adapter.calls).toBe(0)
})

it('rejects a changed claimed message before append and model dispatch', async () => {
  const f = await fixture()
  f.ctx.on('agent/pre-step', async (_payload, next) => {
    const decision = await next()
    return decision.kind === 'enter' ? { ...decision, messages: decision.messages.map(message => message.id === f.message.id
      ? { ...message, content: [{ type: 'text' as const, text: 'changed attributed input' }] } : message) } : decision
  })
  expect(await (await opened(f)).result).toMatchObject({ state: 'unresolved' })
  expect(f.adapter.calls).toBe(0)
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.id === f.message.id)).toHaveLength(0)
})

it.each(['authority', 'abort'] as const)('rechecks prepared context after a held listener loses %s', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() => { release.resolve() })
  const extra = createUserMessage({ content: [{ type: 'text', text: 'held prepared context' }], source: { kind: 'user' } })
  f.ctx.on('agent/pre-step', async (_payload, next) => {
    const decision = await next()
    return decision.kind === 'enter' ? { ...decision, messages: [...decision.messages, extra] } : decision
  })
  f.ctx.on('agent/runtime-context-admission', async ({ message }, next) => {
    await next()
    if (message.id === extra.id) { entered.resolve(); await release.promise }
  })
  const command = await opened(f)
  await entered.promise
  if (mode === 'authority') f.deny()
  else f.agent.cancel({ kind: 'user' })
  release.resolve()
  expect(await command.result).toMatchObject(mode === 'abort' ? { state: 'cut', durable: true } : { state: 'unresolved' })
  expect(f.adapter.calls).toBe(0)
  expect(f.agent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.id === extra.id)).toHaveLength(0)
})


it('returns a direct child then sends one managed follow-up through the real tool', async () => {
  const f = await fixture()
  await f.ctx.plugin(ToolControl)
  const firstJoined = barrier()
  onTestFinished(() => { firstJoined.resolve() })
  let firstOperation: string | undefined
  f.ctx.on('session/event', (session, event) => {
    if (session !== f.agent.session) return
    if (event.type === 'managed-command/participant' && event.data.phase === 'returned') firstOperation ??= event.data.operationId
    if (event.type === 'managed-command/record' && event.data.op === 'settled'
      && event.data.operationId === firstOperation && event.data.result === 'done') firstJoined.resolve()
  }, { global: true })
  let rootCalls = 0, childCalls = 0
  const childIds = new Set<string>()
  f.adapter.body = async function* () {
    const agent = f.ctx.agents.currentInitiator()!
    if (agent !== f.agent) { childCalls++; childIds.add(agent.id); yield* text; return }
    rootCalls++
    if (rootCalls > 2) { yield* text; return }
    if (rootCalls === 2) await firstJoined.promise
    const name = rootCalls === 1 ? 'subagent' : 'send_message'
    const args = JSON.stringify(rootCalls === 1
      ? { name: 'worker', description: 'generated child', prompt: 'first input' }
      : { agent: 'worker', message: 'second input' })
    const id = brandString<ToolCallId>(rootCalls === 1 ? 'create-worker' : 'follow-worker')
    yield { type: 'block-start', index: 0, blockType: 'tool-call' }
    yield { type: 'tool-call-delta', index: 0, id, name, argumentsDelta: args }
    yield { type: 'block-end', index: 0, block: { type: 'tool-call', id, name, arguments: args } }
    yield { type: 'finish', reason: { kind: 'tool-calls' } }
  }
  const command = await opened(f)
  const result = await command.result
  const events = await f.agent.session.readEvents()
  const errors = events.filter(event => event.type === 'tool/result').map(event => event.data)
  expect(childCalls, JSON.stringify(errors)).toBe(2)
  expect(childIds.size).toBe(1)
  expect(result).toMatchObject({ state: 'cut', durable: true })
  expect(events.filter(event => event.type === 'managed-command/participant' && event.data.phase === 'returned')).toHaveLength(2)
})
