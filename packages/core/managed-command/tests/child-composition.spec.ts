import { expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader, SessionSeq } from '@deepseek-ai/dsh-session'
import type { Session, SessionId, SessionEvent } from '@deepseek-ai/dsh-session'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import { defineTool } from '@deepseek-ai/dsh-tools'
import Subagents from '@deepseek-ai/dsh-subagent'
import type { SubagentAdmissionRequest, SubagentChildBinding, SubagentActivationParticipant, SubagentCompletionReceipt, SubagentReturnTicket } from '@deepseek-ai/dsh-subagent'
import * as Spawn from '@deepseek-ai/dsh-subagent-spawn-in-process'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { mountWorkingDirectoryFixture } from '../../../subagent/subagent/tests/working-directory-fixture.ts'
import { MockAdapter, textResponse, toolCallResponse } from '../../agent-loop/tests/mock-adapter.ts'
import { ManagedCommandRoot, createSessionCommandJournal, parseOpenCommandRequest, parseStopCommandRequest, recoverEncodedPriorCommand } from '../src/index.ts'
import type { OperationCause, PermitIdentity } from '../src/index.ts'

function barrier() { const b = Promise.withResolvers<undefined>(); return { ...b, resolve: () => { b.resolve(undefined) } } }
const clock = { wallNow: Date.now, monotonicNow: () => performance.now(), schedule: (ms: number, fn: () => void) => {
  const timer = setTimeout(fn, ms); return () => { clearTimeout(timer) }
} }

/** Real Agent/tool/H1 child and JSONL writers; no general controller or child producer mounting. */
async function fixture(compression: 'none' | 'zstd' = 'none', childOutput?: string, childCount = 1, followups = 0) {
  const directory = await mkdtemp(join(tmpdir(), 'dsh-participant-')), ctx = new Context()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root: directory, compression })
  await ctx.plugin(AgentLoop, {})
  await mountWorkingDirectoryFixture(ctx)
  await ctx.plugin(Subagents)
  await ctx.plugin(Spawn, { providerName: 'spawn' })
  const childText = childOutput === undefined ? textResponse('generated') : [
    { type: 'block-start' as const, index: 0, blockType: 'text' as const },
    { type: 'text-delta' as const, index: 0, text: childOutput },
    { type: 'block-end' as const, index: 0, block: { type: 'text' as const, text: childOutput } },
    { type: 'finish' as const, reason: { kind: 'stop' as const } },
  ]
  const adapter = new MockAdapter([toolCallResponse('spawn-call', 'owned_child', {}), childText, ...Array.from({ length: 20 }, () => textResponse('generated'))])
  ctx.llm.registerAdapter(['mock'], adapter)
  const id = brandString<SessionId>('root-participant')
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id))
  await initial.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } }])
  await initial.close()
  const owner = await ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'mock', model: 'mock' } })
  const root = owner.agent
  const rootWriter = ctx.sessionPersistence.durableLog(root.session)!
  const durableLog = ctx.sessionPersistence.durableLog.bind(ctx.sessionPersistence)
  const rootWriterSpy = vi.spyOn(ctx.sessionPersistence, 'durableLog').mockImplementation(session => session === root.session ? rootWriter : durableLog(session))
  const recovered = await createSessionCommandJournal(root.session, ctx.sessionPersistence,
    { participants: { resolve: async () => undefined } })
  if (recovered.status !== 'ready' || recovered.createChildAdmission === undefined) throw new Error('fixture journal unavailable')
  const permits: string[] = []
  const ledger = new ManagedCommandRoot(id, { journal: recovered.journal, clock,
    authority: { publish: (permit) => {
      permits.push(permit.effect)
      if (hooks.permit === undefined) command.answerPermit({ ...permit, allow: true })
      else hooks.permit(permit)
    } },
  }, recovered.prior)
  const message = createUserMessage({ content: [{ type: 'text', text: 'generated root request' }], source: { kind: 'user' } })
  const opened = ledger.open(parseOpenCommandRequest({ ref: { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' },
    messageId: message.id, deadlineAt: Date.now() + 30000 }), new AbortController())
  if (!opened.opened) throw new Error(opened.code)
  const command = opened.command
  let cause: Extract<OperationCause, { kind: 'tool' }> | undefined, request: SubagentAdmissionRequest | undefined
  let binding: SubagentChildBinding | undefined, participant: SubagentActivationParticipant | undefined
  let allowed = true, rootTurn: SessionEvent<'turn/start'> | undefined
  const admission = recovered.createChildAdmission(command, root, ctx.subagents, (r) => {
    if (!allowed || cause === undefined || r.toolCall.callId !== cause.callId || r.toolCall.rootCallId !== cause.rootCallId) throw new Error('not exact live tool')
    return cause
  })
  const hooks: {
    afterBind?: (binding: SubagentChildBinding) => Promise<void>
    afterComplete?: (receipt: SubagentCompletionReceipt) => Promise<void>
    beforePublish?: (ticket: SubagentReturnTicket) => Promise<void>
    beforeFollowup?: () => Promise<void>
    permit?: (request: PermitIdentity) => void
  } = {}
  const prepare = admission.prepare.bind(admission)
  admission.prepare = async (r) => {
    request = r
    const value = await prepare(r); participant = value.participant
    const bind = value.participant.bind.bind(value.participant)
    value.participant.bind = async (b) => { binding = b; await bind(b); await hooks.afterBind?.(b) }
    const complete = value.participant.complete.bind(value.participant)
    value.participant.complete = async (receipt) => { await complete(receipt); await hooks.afterComplete?.(receipt) }
    const publish = value.participant.publishReturn.bind(value.participant)
    value.participant.publishReturn = async (ticket, effect) => { await hooks.beforePublish?.(ticket); await publish(ticket, effect) }
    return value
  }
  const registration = ctx.subagents.attachAdmission(root, admission)
  const toolEntered = barrier(), toolDone = barrier()
  let activation: Awaited<ReturnType<typeof ctx.subagents.startActivation>> | undefined
  let toolError: unknown
  ctx.tools.register(defineTool({ name: 'owned_child', description: 'Generated direct child fixture', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    async execute(_args, exec) {
      try {
        const events = await root.session.readEvents()
        rootTurn = events.filter((e): e is SessionEvent<'turn/start'> => e.type === 'turn/start').at(-1)!
        expect(command.startTurn({ sessionId: id, startSeq: rootTurn.seq, messageId: message.id,
          operationId: command.promptOperationId })).toEqual({ admitted: true })
        cause = { kind: 'tool', sessionId: id, turnStartSeq: rootTurn.seq, callId: exec.callId, rootCallId: exec.rootCallId }
        toolEntered.resolve()
        for (let index = 0; index < childCount; index++) {
          activation = await ctx.subagents.startActivation({ provider: 'spawn', label: 'owned-child', parent: root,
            prompt: [{ type: 'text', text: 'generated child input' }], delivery: 'parent', signal: exec.signal,
            toolCall: { callId: exec.callId, rootCallId: exec.rootCallId } })
          await activation.completion
          await activation.result
          for (let followup = 0; followup < followups; followup++) {
            await hooks.beforeFollowup?.()
            await ctx.subagents.sendMessage(root, activation.childId, [{ type: 'text', text: 'generated follow-up' }],
              { signal: exec.signal, toolCall: { callId: exec.callId, rootCallId: exec.rootCallId } })
            await ctx.subagents.completionOf(binding!)
          }
        }
        return 'child joined'
      } catch (error) { toolError = error; throw error }
      finally { toolDone.resolve() }
    } }))
  const restored: { id: SessionId; close: () => Promise<void>; detach: () => void }[] = []
  onTestFinished(async () => {
    vi.restoreAllMocks(); command.settle(command.promptOperationId, 'lost'); await registration.dispose(); await owner.dispose()
    for (const item of restored.reverse()) { item.detach(); await item.close() }
    await ctx.fiber.dispose(); await rm(directory, { recursive: true, force: true })
  })
  async function restore(sessionId: SessionId): Promise<Session> {
    rootWriterSpy.mockRestore()
    const data = await ctx.sessionData.open(sessionId, { mode: 'write' })
    const session = ctx.sessions.prepare(data, { mode: 'restore' }); await data.flush()
    const detach = ctx.sessions.enter(session); ctx.sessions.announce(session)
    restored.push({ id: sessionId, close: () => data.close(), detach }); return session
  }
  async function closeRestored(sessionId: SessionId) {
    const index = restored.findIndex(item => item.id === sessionId)
    if (index < 0) throw new Error('missing restored fixture Session')
    const [item] = restored.splice(index, 1)
    item!.detach(); await item!.close()
  }
  async function run() {
    root.followup(message)
    await toolDone.promise; await root.whenIdle()
    if (toolError !== undefined) throw toolError
    const end = (await root.session.readEvents()).filter(e => e.type === 'turn/end').at(-1)!
    expect(command.endTurn(id, rootTurn!.seq, end.seq)).toBe(true)
    expect(command.settle(command.promptOperationId, 'done')).toBe(true)
    return command.result
  }
  return { ctx, root, rootWriter, owner, directory, adapter, command, ledger, message, run, restore, closeRestored, registration, admission,
    toolEntered, toolDone, hooks, permits, journal: recovered.journal, deny: () => { allowed = false },
    get request() { return request! }, get binding() { return binding! },
    get participant() { return participant! }, get activation() { return activation! } }
}

it.each(['none', 'zstd'] as const)('persists real child return then normally restores both exact logs %s', async (compression) => {
  const f = await fixture(compression)
  expect(await f.run()).toMatchObject({ state: 'cut', durable: true })
  const phases = (await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant').map(e => e.data.phase)
  expect(phases).toEqual(['reserved', 'bound', 'child-ended', 'returned'])
  await f.registration.dispose(); await f.owner.dispose()
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  await expect(createSessionCommandJournal(root, f.ctx.sessionPersistence)).rejects.toBeDefined()
  const returned = (await root.readEvents()).filter(e => e.type === 'managed-command/participant')
    .map(e => e.data).filter(e => e.phase === 'returned').at(-1)!
  expect(child.firstLiveSeq).toBe(returned.throughSeq + 1)
  expect(child.seq).toBe(returned.throughSeq + 2)
  expect(f.ctx.sessionPersistence.durableLog(child)).toBeDefined()
  const result = await createSessionCommandJournal(root, f.ctx.sessionPersistence,
    { participants: { resolve: async row => row.childSessionId === child.id
      ? { session: child, persistence: f.ctx.sessionPersistence } : undefined } })
  expect(result).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
})


it.each(['none', 'zstd'] as const)('recovers the same child through three persisted restore cycles %s', async (compression) => {
  const f = await fixture(compression)
  expect(await f.run()).toMatchObject({ state: 'cut', durable: true })
  await f.registration.dispose(); await f.owner.dispose()
  let previousChild: readonly SessionEvent[] | undefined
  for (let cycle = 0; cycle < 3; cycle++) {
    const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
    const returned = (await root.readEvents()).filter(e => e.type === 'managed-command/participant')
      .map(e => e.data).filter(e => e.phase === 'returned').at(-1)!
    expect(child.seq).toBe(returned.throughSeq + 2)
    expect(child.firstLiveSeq).toBe(returned.throughSeq + (cycle === 0 ? 1 : 2))
    expect(child.firstLifecycleSeq).toBe(child.firstLiveSeq)
    const events = await child.readEvents()
    if (previousChild !== undefined) expect(events).toEqual(previousChild)
    previousChild = events
    expect(await createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
      resolve: async () => ({ session: child, persistence: f.ctx.sessionPersistence }),
    } })).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
    await f.closeRestored(child.id); await f.closeRestored(root.id)
  }
})


it.each(['joined', 'final-owner-loss'] as const)('returned proof waits for actual H1 completion: %s', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() =>{  release.resolve() })
  f.hooks.afterComplete = async () => { entered.resolve(); await release.promise }
  const running = f.run(); void running.catch(() => undefined)
  await entered.promise
  const events = await f.root.session.readEvents()
  const managed = events.filter(e => e.type === 'managed-command/record' || e.type === 'managed-command/participant')
  expect(managed.at(-1)).toMatchObject({ type: 'managed-command/participant', data: { phase: 'returned' } })
  expect(f.command.phase).toBe('open')
  const writer = f.ctx.sessionPersistence.durableLog(f.root.session)!
  expect(recoverEncodedPriorCommand(managed.map(e => writer.encodedEntry(e)))).toMatchObject({ state: 'unresolved' })
  const completion = f.activation.completion
  if (completion === undefined) throw new Error('missing actual manager completion')
  let joined = false; void completion.then(() => { joined = true })
  await Promise.resolve(); expect(joined).toBe(false)
  if (mode === 'final-owner-loss') f.deny()
  release.resolve()
  if (mode === 'joined') expect(await running).toMatchObject({ state: 'cut', durable: true })
  else {
    await expect(running).rejects.toBeDefined()
    expect(await f.command.result).toMatchObject({ state: 'unresolved' })
    expect((await f.root.session.readEvents()).some(e => e.type === 'managed-command/record' && e.data.op === 'cut')).toBe(false)
  }
})

it.each(['none', 'zstd'] as const)('accepts a byte-equivalent preexisting empty marker as inert restored state %s', async (compression) => {
  const f = await fixture(compression)
  expect(await f.run()).toMatchObject({ state: 'cut' })
  await f.registration.dispose(); await f.owner.dispose()
  const handle = await f.ctx.sessionPersistence.open(f.request.childId, 'write')
  const marker = { type: 'session/end-seed' as const, seq: SessionSeq(f.binding.session.seq), time: Date.now(), data: {} }
  await handle.append([marker]); await handle.close()
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  expect((await child.readEvents()).at(-1)).toEqual(marker)
  expect(child.firstLiveSeq).toBe(child.seq)
  expect(child.firstLifecycleSeq).toBe(child.seq)
  // Storage cannot distinguish identical inert rows by origin; exact prefix checks still apply.
  expect(await createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
    resolve: async () => ({ session: child, persistence: f.ctx.sessionPersistence }),
  } })).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
})

it.each(['none', 'zstd'] as const)('refuses an actually persisted inherited marker %s', async (compression) => {
  const f = await fixture(compression)
  await f.run(); await f.registration.dispose(); await f.owner.dispose()
  const handle = await f.ctx.sessionPersistence.open(f.request.childId, 'write')
  await handle.append([{ type: 'session/end-seed', seq: SessionSeq(f.binding.session.seq), time: Date.now(), data: { inherited: true } }])
  await handle.close()
  await expect(f.restore(f.request.childId)).rejects.toMatchObject({ name: 'SessionPersistenceCorruptionError' })
})

it.each(['modified-marker', 'additional-tail', 'wrong-handle', 'missing-child'] as const)('refuses child recovery with %s', async (mode) => {
  const f = await fixture()
  expect(await f.run()).toMatchObject({ state: 'cut' })
  await f.registration.dispose(); await f.owner.dispose()
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  const foreign = mode === 'wrong-handle' ? await fixture() : undefined
  if (mode === 'modified-marker') {
    const events = await child.readEvents()
    const read = child.readEvents.bind(child)
    vi.spyOn(child, 'readEvents').mockImplementation(async (...args) => (await read(...args)).map(e => e.seq === events.at(-1)!.seq
      ? { ...e, type: 'session/end-seed', data: { inherited: true } } as SessionEvent : e))
  }
  if (mode === 'additional-tail') child.append('turn/start', { turn: 99 })
  const resolver = { resolve: async () => mode === 'missing-child' ? undefined : {
    session: child, persistence: foreign?.ctx.sessionPersistence ?? f.ctx.sessionPersistence } }
  await expect(createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: resolver })).rejects.toBeDefined()
})

it.each(['initial-row', 'final-row', 'marker-row', 'lifecycle-cursor'] as const)('refuses changed child recovery evidence after repeated restore: %s', async (mode) => {
  const f = await fixture()
  await f.run(); await f.registration.dispose(); await f.owner.dispose()
  const first = await f.restore(f.request.childId)
  await f.closeRestored(first.id)
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  const rows = await child.readEvents(), finalSeq = child.seq - 2
  const before = root.seq
  let changes = 0
  function changed(event: SessionEvent): SessionEvent {
    if (mode === 'initial-row' && event.type === 'agent/inbox/spliced') {
      changes++; return { ...event, data: { ...event.data, inserted: [] } }
    }
    if (mode === 'final-row' && event.seq === finalSeq) {
      changes++; return { ...event, time: event.time + 1 }
    }
    if (mode === 'marker-row' && event.seq === finalSeq + 1) {
      changes++; return { seq: event.seq, time: event.time, type: 'session/end-seed', data: { inherited: true } }
    }
    return event
  }
  const view = f.ctx.sessionPersistence.durableLog(child)!, scan = view.recoveryEntries!.bind(view)
  view.recoveryEntries = options => (async function* () {
    for await (const bytes of scan(options)) {
      const decoded: unknown = JSON.parse(Buffer.from(bytes).toString('utf8'))
      if (decoded === null || typeof decoded !== 'object' || !('seq' in decoded) || typeof decoded.seq !== 'number') {
        throw new Error('invalid fixture row')
      }
      const event = rows.find(row => row.seq === decoded.seq)
      if (event === undefined) throw new Error('missing fixture row')
      yield Buffer.from(JSON.stringify(changed(event)) + '\n')
    }
  })()
  const read = child.readEvents.bind(child)
  vi.spyOn(child, 'readEvents').mockImplementation(async (...args) => (await read(...args)).map(changed))
  const durableLog = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation(session => session === child ? view : durableLog(session))
  if (mode === 'lifecycle-cursor') Object.defineProperty(child, 'firstLifecycleSeq', { value: child.firstLiveSeq - 1 })
  await expect(createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
    resolve: async () => ({ session: child, persistence: f.ctx.sessionPersistence }),
  } })).rejects.toMatchObject({ code: 'MANAGED_COMMAND_JOURNAL' })
  if (mode !== 'lifecycle-cursor') expect(changes).toBeGreaterThan(0)
  expect(root.seq).toBe(before)
})

it('refuses a child append during the final owning reader recheck', async () => {
  const f = await fixture()
  await f.run(); await f.registration.dispose(); await f.owner.dispose()
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  const view = f.ctx.sessionPersistence.durableLog(child)!, scan = view.recoveryEntries!.bind(view)
  let scans = 0
  view.recoveryEntries = options => (async function* () {
    if (++scans === 2) child.append('turn/start', { turn: 200 })
    yield* scan(options)
  })()
  const durableLog = f.ctx.sessionPersistence.durableLog.bind(f.ctx.sessionPersistence)
  vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockImplementation(session => session === child ? view : durableLog(session))
  await expect(createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
    resolve: async () => ({ session: child, persistence: f.ctx.sessionPersistence }),
  } })).rejects.toBeDefined()
  expect(scans).toBe(2)
})

it('a foreign subagent service cannot supply the retained completion', async () => {
  const f = await fixture(), foreign = await fixture()
  vi.spyOn(f.ctx.subagents, 'completionOf').mockImplementation(binding => foreign.ctx.subagents.completionOf(binding))
  await expect(f.run()).rejects.toMatchObject({ code: 'ADMISSION_REFUSED' })
  expect(await f.command.result).toMatchObject({ state: 'unresolved' })
  expect((await f.binding.session.readEvents()).some(e => e.type === 'agent/inbox/spliced' && e.data.inserted.some(m => m.id === f.request.initialMessage.id))).toBe(false)
})


it.each(['release', 'refuse'] as const)('root reservation ACK %s precedes child permit and input', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() =>{  release.resolve() })
  const acknowledge = f.rootWriter.acknowledge.bind(f.rootWriter)
  let held = false
  vi.spyOn(f.rootWriter, 'acknowledge').mockImplementation(async () => {
    if (!held) { held = true; entered.resolve(); await release.promise; if (mode === 'refuse') throw new Error('generated ACK refusal') }
    return acknowledge()
  })
  const running = f.run(); void running.catch(() => undefined)
  await entered.promise
  expect(f.permits).toEqual([])
  expect(f.ctx.agents.get(f.request.childId)).toBeUndefined()
  release.resolve()
  if (mode === 'release') expect(await running).toMatchObject({ state: 'cut' })
  else { await expect(running).rejects.toBeDefined(); expect(await f.command.result).toMatchObject({ state: 'unresolved' }) }
})

it.each(['release', 'reject'] as const)('child owning final ACK %s retains its activation', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() =>{  release.resolve() })
  f.hooks.afterBind = async (binding) => {
    const acknowledge = binding.writer.acknowledge.bind(binding.writer)
    let held = false
    binding.writer.acknowledge = async () => {
      const result = await acknowledge()
      if (!held) { held = true; entered.resolve(); await release.promise; if (mode === 'reject') throw new Error('generated rejected fsync') }
      return result
    }
  }
  const running = f.run(); void running.catch(() => undefined)
  await entered.promise
  expect(f.command.phase).toBe('open')
  expect((await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant').map(e => e.data.phase)).toEqual(['reserved', 'bound'])
  release.resolve()
  if (mode === 'release') expect(await running).toMatchObject({ state: 'cut' })
  else { await expect(running).rejects.toBeDefined(); expect(await f.command.result).toMatchObject({ state: 'unresolved' }) }
})

it('stop cannot certify a returned child before the manager final completion', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(() =>{  release.resolve() })
  f.hooks.afterComplete = async () => { entered.resolve(); await release.promise }
  const running = f.run(); await entered.promise
  expect(f.command.stop(parseStopCommandRequest({ ref: f.command.ref, stopId: 'stop', cause: 'user-cancel' }))).toBe('stopping')
  expect(f.command.phase).toBe('stopping')
  release.resolve()
  expect(await running).toMatchObject({ state: 'cut', cut: { kind: 'stopped' } })
})


it('shares the recovery byte ceiling across actual root and child scans including the final reread', async () => {
  const f = await fixture('none', 'x'.repeat(1024 * 1024))
  await f.run(); await f.registration.dispose(); await f.owner.dispose()
  const child = await f.restore(f.request.childId), root = await f.restore(f.root.id)
  async function size(session: Session) {
    let bytes = 0
    for await (const row of f.ctx.sessionPersistence.durableLog(session)!.recoveryEntries!()) bytes += row.byteLength
    return bytes
  }
  const rootBytes = await size(root), childBytes = await size(child)
  expect(rootBytes).toBeLessThan(4 * 1024 * 1024)
  expect(childBytes).toBeLessThan(4 * 1024 * 1024)
  expect(rootBytes + 2 * childBytes).toBeGreaterThan(4 * 1024 * 1024)
  await expect(createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
    resolve: async () => ({ session: child, persistence: f.ctx.sessionPersistence }),
  } })).rejects.toMatchObject({ code: 'MANAGED_COMMAND_JOURNAL' })
})


it.each(['none', 'zstd'] as const)('keeps two direct child identities in the same command budgets %s', async (compression) => {
  const f = await fixture(compression, undefined, 2)
  expect(await f.run()).toMatchObject({ state: 'cut', cut: { operations: 3 } })
  const participants = (await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant').map(e => e.data)
  expect(participants).toHaveLength(8)
  expect(new Set(participants.map(row => row.childSessionId)).size).toBe(2)
  expect(new Set(participants.map(row => row.runId)).size).toBe(2)
  await f.registration.dispose(); await f.owner.dispose()
  const children = new Map<SessionId, Session>()
  for (const childId of new Set(participants.map(row => row.childSessionId))) children.set(childId, await f.restore(childId))
  const root = await f.restore(f.root.id)
  expect(await createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: {
    resolve: async row => ({ session: children.get(row.childSessionId)!, persistence: f.ctx.sessionPersistence }),
  } })).toMatchObject({ status: 'ready', prior: { state: 'cut' } })
})


it.each(['none', 'zstd'] as const)('recovers two exact residencies of one direct child across three cold cycles %s', async (compression) => {
  const f = await fixture(compression, undefined, 1, 1)
  expect(await f.run()).toMatchObject({ state: 'cut', durable: true })
  const participants = (await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant').map(e => e.data)
  expect(participants.map(p => [p.version, p.phase])).toEqual([
    [1, 'reserved'], [1, 'bound'], [1, 'child-ended'], [1, 'returned'],
    [2, 'reserved'], [2, 'bound'], [2, 'child-ended'], [2, 'returned'],
  ])
  const first = participants[3]!, second = participants[7]!
  if (first.phase !== 'returned' || second.phase !== 'returned' || second.version !== 2) throw new Error('missing exact returns')
  expect(second.childSessionId).toBe(first.childSessionId)
  expect(second.runId).not.toBe(first.runId)
  expect(second.initialMessageId).not.toBe(first.initialMessageId)
  expect(second.startSeq).toBe(first.throughSeq + 2)
  expect(second.previous).toMatchObject({ operationId: first.operationId, messageId: first.messageId, entrySha256: first.entrySha256 })
  expect(f.permits.filter(effect => effect === 'activation')).toHaveLength(2)
  await f.registration.dispose(); await f.owner.dispose()
  for (let cycle = 0; cycle < 3; cycle++) {
    const child = await f.restore(second.childSessionId), root = await f.restore(f.root.id)
    const resolve = vi.fn(async () => ({ session: child, persistence: f.ctx.sessionPersistence }))
    expect(await createSessionCommandJournal(root, f.ctx.sessionPersistence, { participants: { resolve } }))
      .toMatchObject({ status: 'ready', prior: { state: 'cut' } })
    expect(resolve).toHaveBeenCalledExactlyOnceWith(second)
    expect(child.seq).toBe(second.throughSeq + 2)
    await f.closeRestored(child.id); await f.closeRestored(root.id)
  }
})

it.each(['content', 'tool identity'] as const)('snapshots follow-up %s before queued child admission', async (change) => {
  const f = await fixture('none', undefined, 1, 1)
  const send = f.ctx.subagents.sendMessage.bind(f.ctx.subagents)
  vi.spyOn(f.ctx.subagents, 'sendMessage').mockImplementation((sender, childId, content, options) => {
    const toolCall = { ...options.toolCall! }
    const supplied = { ...options, toolCall }
    const pending = send(sender, childId, content, supplied)
    if (change === 'content') {
      const first = content[0]
      if (first?.type !== 'text') throw new Error('missing text fixture')
      first.text = 'caller changed nested text'
      content.push({ type: 'text', text: 'caller appended input' })
    } else {
      toolCall.callId = brandString<typeof toolCall.callId>('caller-changed-call')
      toolCall.rootCallId = brandString<typeof toolCall.rootCallId>('caller-changed-root-call')
    }
    supplied.signal = AbortSignal.abort(new Error('replacement must not affect the admitted signal'))
    return pending
  })
  expect(await f.run()).toMatchObject({ state: 'cut', durable: true })
  const text = f.request.initialMessage.content.filter(block => block.type === 'text').map(block => block.text).join('\n')
  expect(text).toContain('generated follow-up')
  expect(text).not.toContain('caller changed')
  expect(text).not.toContain('caller appended')
  expect(f.request.toolCall).toEqual({ callId: 'spawn-call', rootCallId: 'spawn-call' })
  expect(Object.isFrozen(f.request.initialMessage.content)).toBe(true)
  expect(f.request.initialMessage.content.every(Object.isFrozen)).toBe(true)
  expect(Object.isFrozen(f.request.toolCall)).toBe(true)
  expect(f.request.signal.aborted).toBe(false)
  const returned = (await f.root.session.readEvents()).filter(event => event.type === 'managed-command/participant' && event.data.phase === 'returned')
  expect(returned).toHaveLength(2)
})

it('a third residency refuses without a third activation or fallback', async () => {
  const f = await fixture('none', undefined, 1, 2)
  await expect(f.run()).rejects.toMatchObject({ code: 'ADMISSION_REFUSED' })
  expect(f.permits.filter(effect => effect === 'activation')).toHaveLength(2)
  expect((await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant' && e.data.phase === 'bound')).toHaveLength(2)
})

it.each(['authority', 'tail'] as const)('follow-up refuses changed %s before another child input', async (change) => {
  const f = await fixture('none', undefined, 1, 1)
  f.hooks.beforeFollowup = async () => {
    if (change === 'authority') f.deny()
    else {
      const log = await f.ctx.sessionPersistence.open(f.request.childId, 'write')
      try { await log.append([{ type: 'turn/start', seq: SessionSeq(f.binding.session.seq), time: Date.now(), data: { turn: 99 } }]) }
      finally { await log.close() }
    }
  }
  await expect(f.run()).rejects.toBeDefined()
  expect((await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant' && e.data.phase === 'bound')).toHaveLength(1)
})


it('lost follow-up reservation ACK retains uncertainty and never retries input', async () => {
  const f = await fixture('none', undefined, 1, 1)
  f.hooks.beforeFollowup = async () => { vi.spyOn(f.rootWriter, 'acknowledge').mockRejectedValueOnce(new Error('generated lost ACK')) }
  await expect(f.run()).rejects.toBeDefined()
  const rows = (await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant')
  expect(rows.filter(e => e.data.phase === 'reserved')).toHaveLength(2)
  expect(rows.filter(e => e.data.phase === 'bound')).toHaveLength(1)
  expect(await f.command.result).toMatchObject({ state: 'unresolved' })
  await expect(f.ctx.subagents.sendMessage(f.root, f.activation.childId, [{ type: 'text', text: 'must not replay' }],
    { signal: new AbortController().signal, toolCall: f.request.toolCall })).rejects.toBeDefined()
  expect((await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant')).toEqual(rows)
})

it.each(['revoke', 'stop'] as const)('held second activation permit checks %s before materialization', async (mode) => {
  const f = await fixture('none', undefined, 1, 1), offered = barrier()
  let request: PermitIdentity | undefined
  f.hooks.beforeFollowup = async () => { f.hooks.permit = (permit) => { request = permit; offered.resolve() } }
  const running = f.run(); void running.catch(() => undefined)
  await offered.promise
  expect(request?.effect).toBe('activation')
  if (mode === 'revoke') { f.deny(); f.command.answerPermit({ ...request!, allow: true }) }
  else expect(f.command.stop(parseStopCommandRequest({ ref: f.command.ref, stopId: 'follow-stop', cause: 'user-cancel' }))).toBe('stopping')
  await expect(running).rejects.toBeDefined()
  expect((await f.root.session.readEvents()).filter(e => e.type === 'managed-command/participant' && e.data.phase === 'bound')).toHaveLength(1)
  expect(await f.command.result).toMatchObject({ state: 'unresolved' })
})

it.each(['hold', 'refuse', 'stop', 'deadline-stop', 'abort', 'authority'] as const)('joins the restored child live flush before follow-up input: %s', async (mode) => {
  const f = await fixture('none', undefined, 1, 1), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  f.hooks.beforeFollowup = async () => {
    const flush = f.ctx.sessions.flush.bind(f.ctx.sessions)
    vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (session) => {
      if (session.id === f.request.childId) {
        entered.resolve(); await release.promise
        if (mode === 'refuse') return false
      }
      return flush(session)
    })
  }
  let childCalls = 0
  const stream = f.adapter.stream.bind(f.adapter)
  vi.spyOn(f.adapter, 'stream').mockImplementation((options) => {
    if (f.ctx.agents.currentInitiator()?.id !== f.root.id) childCalls++
    return stream(options)
  })
  const run = f.run(); void run.catch(() => undefined)
  await entered.promise
  expect((await f.root.session.readEvents()).filter(event => event.type === 'managed-command/participant' && event.data.phase === 'bound')).toHaveLength(1)
  const calls = childCalls
  let joined = false
  void run.finally(() => { joined = true }).catch(() => undefined)
  if (mode === 'stop' || mode === 'deadline-stop') f.command.stop(parseStopCommandRequest({ ref: f.command.ref, stopId: 'flush-stop',
    cause: mode === 'stop' ? 'user-cancel' : 'deadline-exceeded' }))
  if (mode === 'authority') f.deny()
  if (mode === 'abort') f.root.cancel({ kind: 'user' })
  await new Promise<void>(resolve => setImmediate(resolve)); expect(joined).toBe(false)
  expect(childCalls).toBe(calls)
  release.resolve()
  if (mode !== 'hold') {
    await expect(run).rejects.toBeDefined()
    expect(childCalls).toBe(calls)
    expect((await f.root.session.readEvents()).filter(event => event.type === 'managed-command/participant' && event.data.phase === 'bound')).toHaveLength(1)
  }
  else expect(await run).toMatchObject({ state: 'cut', durable: true })
})
