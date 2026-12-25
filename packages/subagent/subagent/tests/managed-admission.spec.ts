import { expect, it, onTestFinished, vi } from 'vitest'
import { Context, symbols } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import * as Spawn from '@deepseek-ai/dsh-subagent-spawn-in-process'
import { brandString } from '@deepseek-ai/dsh-brand'
import type { SessionId } from '@deepseek-ai/dsh-session'
import type { ToolCallId } from '@deepseek-ai/dsh-llm'
import { mkdtemp, rm, open, type FileHandle } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import Subagents from '../src/index.ts'
import type { SubagentAdmission, SubagentAdmissionRequest, SubagentActivationParticipant, SubagentChildBinding, SubagentCompletionReceipt, SubagentReturnTicket } from '../src/index.ts'
import { mountWorkingDirectoryFixture } from './working-directory-fixture.ts'
import { MockAdapter, textResponse } from '../../../core/agent-loop/tests/mock-adapter.ts'

function barrier() { const b = Promise.withResolvers<undefined>(); return { ...b, resolve: () => { b.resolve(undefined) } } }
async function fixture(compression: 'none' | 'zstd' = 'none') {
  const root = await mkdtemp(join(tmpdir(), 'dsh-child-admission-')), ctx = new Context()
  await mountAgentLoopTestDependencies(ctx)
  await ctx.plugin(Jsonl, { root, compression })
  await ctx.plugin(AgentLoop, {})
  await mountWorkingDirectoryFixture(ctx)
  await ctx.plugin(Subagents)
  await ctx.plugin(Spawn, { providerName: 'spawn' })
  const adapter = new MockAdapter(Array.from({ length: 30 }, () => textResponse('generated response')))
  ctx.llm.registerAdapter(['mock'], adapter)
  const parent = await ctx.agentLoop.create(brandString<SessionId>('parent'), { provider: 'mock', model: 'mock' })
  let request: SubagentAdmissionRequest | undefined, binding: SubagentChildBinding | undefined, ticket: SubagentReturnTicket | undefined
  let current = true
  const failed: SubagentCompletionReceipt[] = [], completed: SubagentCompletionReceipt[] = []
  const bound = barrier(), prepared = barrier(), failedSignal = barrier()
  const participant: SubagentActivationParticipant = {
    async bind(value) { binding = value; bound.resolve() },
    async prepareReturn(r, _result, message) { ticket = { request: r, message }; prepared.resolve(); return ticket },
    async publishReturn(t, publish) {
      expect(t).toBe(ticket); publish()
      await parent.whenIdle()
      const event = parent.session.snapshotEvents().find(e => e.type === 'user/message' && e.data.id === t.message.id)
      expect(event).toBeDefined()
      const ack = await ctx.sessionPersistence.durableLog(parent.session)!.acknowledge()
      expect(ack.through.seq).toBeGreaterThanOrEqual(event!.seq)
    },
    async complete(receipt) { completed.push(receipt) },
    async fail(receipt) { failed.push(receipt); failedSignal.resolve() },
  }
  const admission: SubagentAdmission = {
    assertCurrent(r) { if (!current || r !== request) throw new Error('owner changed') },
    async prepare(r) { request = r; return { participant, start: starter => starter() } },
  }
  // Capture the request before the first synchronous authority check.
  admission.assertCurrent = (r) => { request ??= r; if (!current || r !== request) throw new Error('owner changed') }
  const registration = ctx.subagents.attachAdmission(parent, admission)
  onTestFinished(async () => {
    vi.restoreAllMocks(); await registration.dispose(); await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true })
  })
  const spec = { provider: 'spawn', label: 'child', parent, prompt: [{ type: 'text' as const, text: 'generated task' }], delivery: 'parent' as const,
    signal: new AbortController().signal, toolCall: { callId: brandString<ToolCallId>('call'), rootCallId: brandString<ToolCallId>('call') } }
  return { root, ctx, parent, adapter, participant, admission, registration, spec, bound, prepared, failedSignal, failed, completed,
    get request() { return request! }, get binding() { return binding! }, get ticket() { return ticket! }, deny: () => { current = false } }
}

it.each(['none', 'zstd'] as const)('joins actual local child writer, immutable return and disposal before completion %s', async (compression) => {
  const f = await fixture(compression)
  const starts: string[] = []
  f.ctx.on('subagent/start', (info) => { starts.push(info.runId) })
  const activation = await f.ctx.subagents.startActivation(f.spec)
  expect(activation.messageId).toBe(f.request.initialMessage.id)
  expect(starts).toEqual([f.request.runId])
  expect(Object.isFrozen(f.request.initialMessage.content)).toBe(true)
  const completion = await activation.completion
  expect(completion?.state).toBe('joined')
  expect(completion?.request).toBe(f.request)
  await activation.result
  expect(f.ctx.agents.get(activation.childId)).toBeUndefined()
  expect(f.completed).toHaveLength(1); expect(f.failed).toHaveLength(0)
  const receipt = f.completed[0]!
  expect(receipt.childAck!.through).toBe(f.binding.session.snapshotEvents().at(-1))
  expect(receipt.returnTicket).toBe(f.ticket)
  const restored = await f.ctx.agents.resume({ resumeSessionId: activation.childId, agentOptions: { provider: 'mock', model: 'mock' } })
  try { expect(restored.agent.session.snapshotEvents().slice(0, f.binding.session.seq)).toEqual(f.binding.session.snapshotEvents()) }
  finally { await restored.dispose() }
  expect(await f.registration.dispose()).toEqual([])
})

it('holds the admission permit before any child materialization and stops without fallback', async () => {
  const f = await fixture(), held = barrier(), entered = barrier()
  onTestFinished(held.resolve)
  const prepare = f.admission.prepare.bind(f.admission)
  f.admission.prepare = async (r) => { entered.resolve(); await held.promise; return prepare(r) }
  const create = vi.spyOn(f.ctx.agents, 'create')
  const start = f.ctx.subagents.startActivation(f.spec)
  void start.catch(() => undefined)
  await entered.promise
  expect(create).not.toHaveBeenCalled(); expect(f.adapter.requests).toHaveLength(0)
  f.registration.close(); held.resolve()
  await expect(start).rejects.toBeDefined()
  expect(create).not.toHaveBeenCalled()
  expect(f.failed).toHaveLength(1); expect(f.failed[0]!.state).toBe('not-started')
})

it('holds child binding before initial input and joins rollback after authority loss', async () => {
  const f = await fixture(), held = barrier(), entered = barrier()
  onTestFinished(held.resolve)
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (b) => { await bind(b); entered.resolve(); await held.promise }
  const start = f.ctx.subagents.startActivation(f.spec); void start.catch(() => undefined)
  await entered.promise
  expect(f.adapter.requests).toHaveLength(0)
  f.deny(); held.resolve()
  await expect(start).rejects.toThrow('owner changed')
  expect(f.ctx.agents.get(f.request.childId)).toBeUndefined()
  expect(f.failed[0]!.state).toBe('unresolved')
})

it.each(['deferred', 'duplicate', 'after-start'] as const)('does not create a second child after %s starter misuse', async (mode) => {
  const f = await fixture()
  let late: (() => unknown) | undefined
  f.admission.prepare = async () => ({ participant: f.participant, start<T>(starter: () => T): T {
    if (mode === 'deferred') { late = starter; throw new Error('deferred refused') }
    const value = starter()
    if (mode === 'duplicate') starter()
    if (mode === 'after-start') throw new Error('after actual start')
    return value
  } })
  const create = vi.spyOn(f.ctx.agents, 'create')
  await expect(f.ctx.subagents.startActivation(f.spec)).rejects.toBeDefined()
  if (late !== undefined) expect(late).toThrow()
  expect(create).toHaveBeenCalledTimes(mode === 'deferred' ? 0 : 1)
  expect(f.ctx.agents.get(f.request.childId)).toBeUndefined()
  expect(f.failed.at(-1)!.state).toBe(mode === 'deferred' ? 'not-started' : 'unresolved')
})

it.each(['reject', 'mutate', 'close', 'service'] as const)('does not confirm a child after final owning ACK %s', async (mode) => {
  const f = await fixture(), entered = barrier(), held = barrier()
  onTestFinished(held.resolve)
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (b) => {
    await bind(b)
    const acknowledge = b.writer.acknowledge.bind(b.writer)
    b.writer.acknowledge = async () => {
      const ack = await acknowledge(); entered.resolve(); await held.promise
      if (mode === 'reject') throw new Error('fsync failed')
      if (mode === 'mutate') b.session.append('turn/start', { turn: 100 })
      if (mode === 'close') b.writer.encodedEntry = () => { throw new Error('writer closing') }
      if (mode === 'service') f.deny()
      return ack
    }
  }
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.completed).toHaveLength(0); expect(f.ctx.agents.get(activation.childId)).toBeDefined()
  held.resolve()
  expect(await activation.completion).toMatchObject({ state: 'unresolved' })
  await expect(activation.result).rejects.toBeDefined()
  expect(f.completed).toHaveLength(0); expect(f.adapter.requests).toHaveLength(1)
})

it('waits for the selected parent publisher and never resends after a lost reply', async () => {
  const f = await fixture(), held = barrier(), entered = barrier()
  onTestFinished(held.resolve)
  f.participant.publishReturn = async (_ticket, publish) => { publish(); entered.resolve(); await held.promise; throw new Error('lost reply') }
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  await entered.promise
  let joined = false
  const join = f.registration.join().then((value) => { joined = true; return value })
  await Promise.resolve(); expect(joined).toBe(false)
  held.resolve()
  expect(await activation.completion).toMatchObject({ state: 'unresolved' })
  expect(await join).toHaveLength(1)
  await f.parent.whenIdle()
  expect(f.parent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.id === f.ticket.message.id)).toHaveLength(1)
  expect(f.completed).toHaveLength(0)
})

it.each(['caller', 'external', 'fork', 'cause'] as const)('refuses unsupported managed %s before creation', async (mode) => {
  const f = await fixture()
  f.ctx.subagents.registerProvider({ name: 'external', capabilities: { agentOptions: false, agentPreset: false, depthLimit: false }, inheritsParentContext: false,
    start: async () => { throw new Error('must not start') } })
  f.ctx.subagents.registerProvider({ name: 'fork', continuable: true, inheritsParentContext: true,
    capabilities: { agentOptions: true, agentPreset: false, depthLimit: true } })
  const { toolCall, ...ordinary } = f.spec
  const spec = mode === 'cause' ? ordinary : { ...f.spec, ...(mode === 'caller' ? { delivery: 'caller' as const } : { provider: mode }) }
  await expect(f.ctx.subagents.startActivation(spec)).rejects.toMatchObject({ code: 'ADMISSION_REFUSED' })
  expect(f.adapter.requests).toHaveLength(0)
  expect(toolCall.callId).toBe('call')
})

it.each(['closing-writer', 'foreign-source', 'replaced-service'] as const)('refuses actual %s during the child acknowledgement', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (b) => {
    await bind(b)
    const acknowledge = b.writer.acknowledge.bind(b.writer)
    b.writer.acknowledge = async () => {
      const ack = await acknowledge(); entered.resolve(); await release.promise; return ack
    }
  }
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  await entered.promise
  const persistence = f.ctx.sessionPersistence
  if (!(persistence instanceof Jsonl.JsonlSessionPersistence)) throw new Error('expected JSONL persistence')
  const writer = persistence['tracker']['writers'].get(activation.childId)
  if (writer == null) throw new Error('expected owning child writer')
  let restore = () => {}
  if (mode === 'closing-writer') await writer.close()
  else if (mode === 'foreign-source') {
    const { createUnpublishedSession, MemorySessionDataService } = await import('@deepseek-ai/dsh-agent-loop-testkit')
    const foreign = new Context()
    const { default: SessionStore } = await import('@deepseek-ai/dsh-session-store')
    await foreign.plugin(SessionStore)
    await foreign.plugin(MemorySessionDataService)
    onTestFinished(() => foreign.fiber.dispose())
    writer.bindSource(await createUnpublishedSession(foreign, { id: activation.childId }))
  } else {
    // Replace the provision value without running a replacement backend or closing the retained writer.
    const original = (persistence as Jsonl.JsonlSessionPersistence & {
      readonly [symbols.original]?: Jsonl.JsonlSessionPersistence
    })[symbols.original] ?? persistence
    original['ctx'].set('sessionPersistence', Object.create(original))
    restore = () => { original['ctx'].set('sessionPersistence', original) }
  }
  release.resolve()
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(f.completed).toHaveLength(0)
  restore()
})

it('joins a held raw child disposer before parent publication or registration disposal', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  const create = f.ctx.agents.create.bind(f.ctx.agents)
  vi.spyOn(f.ctx.agents, 'create').mockImplementation(async (options) => {
    const handle = await create(options), dispose = handle.dispose.bind(handle)
    return { agent: handle.agent, dispose: async () => { entered.resolve(); await release.promise; await dispose() } }
  })
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.completed).toHaveLength(0); expect(f.parent.session.snapshotEvents().some(e => e.type === 'user/message')).toBe(false)
  let joined = false
  const disposal = f.registration.dispose().then((value) => { joined = true; return value })
  await Promise.resolve(); expect(joined).toBe(false)
  release.resolve()
  expect((await disposal)[0]!.state).toBe('unresolved')
  expect((await activation.completion)?.state).toBe('unresolved')
})

it('refuses a forged return ticket and never publishes a replacement', async () => {
  const f = await fixture(), prepare = f.participant.prepareReturn.bind(f.participant)
  f.participant.prepareReturn = async (request, result, message) => {
    await prepare(request, result, message)
    return { request, message: { ...message } }
  }
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(f.adapter.requests).toHaveLength(1); expect(f.failed).toHaveLength(1)
})

it('checks the actual parent inbox commit even when the participant claims success', async () => {
  const f = await fixture()
  f.participant.publishReturn = async (_ticket, publish) => {
    const spy = vi.spyOn(f.parent, 'followup').mockImplementation(() => {})
    try { publish() } finally { spy.mockRestore() }
  }
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(f.completed).toHaveLength(0)
})

it('rejects duplicate and retained return callbacks without duplicate parent messages', async () => {
  const f = await fixture()
  let late: (() => void) | undefined
  const publish = f.participant.publishReturn.bind(f.participant)
  f.participant.publishReturn = async (ticket, callback) => {
    late = callback
    await publish(ticket, callback)
    expect(callback).toThrow('cannot be replayed')
  }
  const activation = await f.ctx.subagents.startActivation(f.spec)
  expect((await activation.completion)?.state).toBe('joined')
  expect(late).toThrow('cannot be replayed')
  expect(f.parent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.id === f.ticket.message.id)).toHaveLength(1)
})

it('retires joined owner entries and preserves ordinary activation after disposal', async () => {
  const f = await fixture()
  for (let index = 0; index < 3; index++) {
    if (index > 0) f.admission.assertCurrent = () => {}
    const activation = await f.ctx.subagents.startActivation(f.spec)
    expect((await activation.completion)?.state).toBe('joined')
    expect(await f.registration.join()).toEqual([])
  }
  await f.registration.dispose()
  const manager = f.ctx.subagents['manager']!
  expect(manager['admissions'].size).toBe(0)
  const ordinary = await f.ctx.subagents.startActivation({ ...f.spec, delivery: 'caller' })
  expect(ordinary.completion).toBeUndefined()
  await ordinary.result
})

it.each(['hold', 'reject'] as const)('waits for actual owning file fsync %s without a completion shortcut', async (mode) => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  const probe = await open(join(f.root, 'sync-probe'), 'w')
  const prototype = Object.getPrototypeOf(probe) as { sync(): Promise<void> }
  await probe.close()
  // oxlint-disable-next-line typescript/unbound-method -- The fixture calls the saved method with each actual FileHandle receiver.
  const sync = prototype.sync
  let intercepted = false, bound = false
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (value) => { await bind(value); bound = true }
  const spy = vi.spyOn(prototype, 'sync').mockImplementation(async function (this: FileHandle) {
    // Header materialization syncs its directory before startActivation returns.
    // Hold the bound child's actual file acknowledgement, not that startup sync.
    if (bound && (await this.stat()).isFile()) {
      if (!intercepted) { intercepted = true; entered.resolve(); await release.promise }
      if (mode === 'reject') throw new Error('generated owned fsync refusal')
    }
    return sync.call(this)
  })
  const activation = await f.ctx.subagents.startActivation(f.spec); void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.completed).toHaveLength(0)
  release.resolve()
  const receipt = await activation.completion
  spy.mockRestore()
  expect(receipt?.state).toBe(mode === 'hold' ? 'joined' : 'unresolved')
})

it('captures the supplied initial message before a held directory resolution', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  const ensure = f.ctx.workingDirectory.ensure.bind(f.ctx.workingDirectory)
  vi.spyOn(f.ctx.workingDirectory, 'ensure').mockImplementation(async (...args) => {
    entered.resolve(); await release.promise; return ensure(...args)
  })
  const start = f.ctx.subagents.startActivation(f.spec)
  await entered.promise
  f.spec.prompt[0]!.text = 'changed after admission'
  release.resolve()
  const activation = await start
  expect((await activation.completion)?.state).toBe('joined')
  expect(JSON.stringify(f.request.initialMessage)).toContain('generated task')
  expect(JSON.stringify(f.request.initialMessage)).not.toContain('changed after admission')
})

it('keeps concurrent sibling requests, writers and return identities distinct', async () => {
  const f = await fixture(), requests = new Set<SubagentAdmissionRequest>(), tickets = new Set<SubagentReturnTicket>()
  f.admission.assertCurrent = (request) => {
    expect(request.root).toBe(f.parent); expect(request.session).toBe(f.parent.session); requests.add(request)
  }
  f.participant.prepareReturn = async (request, _result, message) => {
    const ticket = { request, message }; tickets.add(ticket); return ticket
  }
  f.participant.publishReturn = async (ticket, publish) => {
    expect(tickets.has(ticket)).toBe(true); publish(); await f.parent.whenIdle()
    await f.ctx.sessionPersistence.durableLog(f.parent.session)!.acknowledge()
  }
  const activations = await Promise.all([f.ctx.subagents.startActivation(f.spec), f.ctx.subagents.startActivation(f.spec)])
  const receipts = await Promise.all(activations.map(activation => activation.completion ?? Promise.reject(new Error('missing managed completion'))))
  expect(receipts.map(receipt => receipt?.state)).toEqual(['joined', 'joined'])
  expect(new Set([...requests].map(request => request.runId)).size).toBe(2)
  expect(new Set([...tickets].map(ticket => ticket.message.id)).size).toBe(2)
  expect(await f.registration.dispose()).toEqual([])
})

it('refuses a removed provider after child ACK without a replacement return', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  const unregister = f.ctx.subagents.registerProvider({ name: 'selected', continuable: true, inheritsParentContext: false,
    capabilities: { agentOptions: true, agentPreset: true, depthLimit: true } })
  const prepare = f.participant.prepareReturn.bind(f.participant)
  f.participant.prepareReturn = async (...args) => {
    const ticket = await prepare(...args); entered.resolve(); await release.promise; return ticket
  }
  const activation = await f.ctx.subagents.startActivation({ ...f.spec, provider: 'selected' }); void activation.result.catch(() => undefined)
  await entered.promise; unregister(); release.resolve()
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(f.completed).toHaveLength(0); expect(f.adapter.requests).toHaveLength(1)
})

it('joins an asynchronous guard and refuses its deferred starter before any creation', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  f.admission.prepare = async () => ({ participant: f.participant, start<T>(starter: () => T): T {
    const deferred = (async () => { entered.resolve(); await release.promise; return starter() })()
    return deferred as T
  } })
  const create = vi.spyOn(f.ctx.agents, 'create')
  let joined = false
  const start = f.ctx.subagents.startActivation(f.spec).finally(() => { joined = true })
  void start.catch(() => undefined)
  await entered.promise; await Promise.resolve()
  expect(joined).toBe(false); expect(create).not.toHaveBeenCalled()
  release.resolve()
  await expect(start).rejects.toMatchObject({ code: 'ADMISSION_REFUSED' })
  expect(create).not.toHaveBeenCalled(); expect(f.failed[0]!.state).toBe('not-started')
})


it('keeps a replacement admission when an earlier registration is disposed again', async () => {
  const f = await fixture()
  await f.registration.dispose()
  const replacement = f.ctx.subagents.attachAdmission(f.parent, f.admission)
  try {
    await f.registration.dispose()
    const { toolCall: _toolCall, ...ordinary } = f.spec
    await expect(f.ctx.subagents.startActivation(ordinary)).rejects.toMatchObject({ code: 'ADMISSION_REFUSED' })
  } finally { await replacement.dispose() }
})

it.each(['all', 'descendants'] as const)('joins a removed child’s held return during %s drain', async (mode) => {
  const f = await fixture(), held = barrier(), entered = barrier()
  onTestFinished(held.resolve)
  f.participant.publishReturn = async (_ticket, publish) => {
    entered.resolve(); await held.promise; publish()
  }
  const activation = await f.ctx.subagents.startActivation(f.spec)
  void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.ctx.agents.get(activation.childId)).toBeUndefined()
  let joined = false
  const draining = (mode === 'all' ? f.ctx.subagents['manager']!.drain() : f.ctx.subagents.drainDescendants([f.parent]))
    .then(() => { joined = true })
  try {
    await new Promise<void>(resolve => setImmediate(resolve))
    expect(joined).toBe(false)
  } finally { held.resolve(); await draining }
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(f.parent.session.snapshotEvents().filter(e => e.type === 'user/message' && e.data.id === f.ticket.message.id)).toHaveLength(0)
  expect(f.completed).toHaveLength(0)
})

it('joins a removed child return once and does not spin on its retained unknown receipt', async () => {
  const f = await fixture(), held = barrier(), entered = barrier()
  onTestFinished(held.resolve)
  f.participant.publishReturn = async () => { entered.resolve(); await held.promise; throw new Error('publication unknown') }
  const activation = await f.ctx.subagents.startActivation(f.spec)
  void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.ctx.agents.get(activation.childId)).toBeUndefined()
  let joined = false
  const waiting = f.ctx.subagents.waitForTreeWork(f.parent).then((value) => { joined = true; return value })
  try {
    await new Promise<void>(resolve => setImmediate(resolve))
    expect(joined).toBe(false)
  } finally { held.resolve() }
  expect(await waiting).toBe(true)
  expect((await activation.completion)?.state).toBe('unresolved')
  expect(await f.ctx.subagents.waitForTreeWork(f.parent)).toBe(false)
  expect(await f.registration.join()).toHaveLength(1)
})


it('completionOf retains the actual manager completion through the final check', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  let actual!: Promise<SubagentCompletionReceipt>
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (b) => {
    await bind(b); actual = f.ctx.subagents.completionOf(b)
    expect(() => f.ctx.subagents.completionOf({ ...b })).toThrow()
  }
  const complete = f.participant.complete.bind(f.participant)
  f.participant.complete = async (receipt) => { await complete(receipt); entered.resolve(); await release.promise }
  const activation = await f.ctx.subagents.startActivation(f.spec)
  await entered.promise
  expect(actual).toBe(activation.completion)
  expect(() => f.ctx.subagents.completionOf({ ...f.binding })).toThrow()
  let settled = false
  void actual.then(() => { settled = true })
  await Promise.resolve(); expect(settled).toBe(false)
  release.resolve()
  expect(await actual).toBe(f.completed[0])
  await activation.result
})

it('completionOf cannot turn a returned receipt into success after the final owner check fails', async () => {
  const f = await fixture(), entered = barrier(), release = barrier()
  onTestFinished(release.resolve)
  let actual!: Promise<SubagentCompletionReceipt>
  const bind = f.participant.bind.bind(f.participant)
  f.participant.bind = async (b) => {
    await bind(b); actual = f.ctx.subagents.completionOf(b)
    expect(() => f.ctx.subagents.completionOf({ ...b })).toThrow()
  }
  const complete = f.participant.complete.bind(f.participant)
  f.participant.complete = async (receipt) => { await complete(receipt); entered.resolve(); await release.promise }
  const activation = await f.ctx.subagents.startActivation(f.spec)
  void activation.result.catch(() => undefined)
  await entered.promise
  expect(f.completed[0]?.state).toBe('joined')
  f.deny(); release.resolve()
  expect(await actual).toMatchObject({ state: 'unresolved' })
  expect(await actual).not.toBe(f.completed[0])
  await expect(activation.result).rejects.toBeDefined()
})
