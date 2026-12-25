import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import type { Agent } from '@deepseek-ai/dsh-agent'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { createDetachedSession, unsupportedModel, unsupportedInbox, registerTestAgent } from '@deepseek-ai/dsh-agent-loop-testkit'
import { brandString } from '@deepseek-ai/dsh-brand'
import { SessionSeq } from '@deepseek-ai/dsh-session'
import type { SessionId } from '@deepseek-ai/dsh-session'
import type { JobAdmission, JobAdmissionOutcome, JobAdmissionPermit, JobAdmissionRequest, JobOutcome, JobSpec, JobId } from '@deepseek-ai/dsh-jobs'
import LocalJobRegistry from '../src/index.ts'

const pumpControl = vi.hoisted(() => ({ hold: undefined as Promise<void> | undefined, entered: undefined as (() => void) | undefined }))
vi.mock('../src/pump.ts', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../src/pump.ts')>()
  return { ...actual, startPump(...args: Parameters<typeof actual.startPump>) {
    const pump = actual.startPump(...args), hold = pumpControl.hold, entered = pumpControl.entered
    if (!hold) return pump
    return { done: pump.done.then(async () => { entered?.(); await hold }) }
  } }
})

function barrier<T = void>() { return Promise.withResolvers<T>() }
async function tick() { await new Promise<void>(resolve => setImmediate(resolve)) }
async function fixture(maxConcurrentJobsPerOwner = 10) {
  const ctx = new Context()
  await ctx.plugin(PersistedSessionDataService); await ctx.plugin(SessionProjectionRegistry); await ctx.plugin(AgentRegistry)
  const registry = ctx.plugin(LocalJobRegistry, { maxConcurrentJobsPerOwner }); await registry
  ctx.jobs.attachController('generated', {
    async enqueue(request) { return ctx.jobs.publishCompletion(request.id, request.owner,
      { id: request.completionMessageId, role: 'user', content: [], source: { kind: 'user' } }, () => {}) },
    async close() {},
  })
  const scope = ctx.plugin(() => {})
  const id = brandString<SessionId>('owner'), session = await createDetachedSession(ctx, { id })
  const agent: Agent = { id, session, ctx: scope.ctx, options: {}, model: unsupportedModel(), inbox: unsupportedInbox(), status: 'idle',
    send() {}, followup() {}, inject() {}, wake() {}, cancel() {}, steer: () => ({ outcome: Promise.resolve({ status: 'rejected' }) }),
    runMaintenance: job => job(new AbortController().signal), whenIdle: () => Promise.resolve() }
  await registerTestAgent(ctx, agent)
  const done = barrier<JobOutcome>(), entered = barrier(), outcomes: JobAdmissionOutcome[] = [], requests: JobAdmissionRequest[] = []
  let runs = 0, cancels = 0
  const spec: JobSpec = { kind: 'bash', label: 'generated', owner: id,
    run() { runs++; return { done: done.promise, cancel() { cancels++; done.resolve({ status: 'killed' }) } } } }
  const permit: JobAdmissionPermit = { run: start => start(), complete: (outcome) => { outcomes.push(outcome) } }
  const admission: JobAdmission = {
    async admit(request) { requests.push(request); entered.resolve(); return permit },
    refuseCompletion(request) { return { state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId } },
    async publishCompletion(request) { return { state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId } },
    trackCollection(request) { return { receipt: Promise.resolve({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId }) } },
  }
  onTestFinished(async () => { done.resolve({ status: 'completed' }); await ctx.fiber.dispose() })
  return { ctx, agent, scope, registry, spec, permit, admission, requests, outcomes, done, entered,
    get runs() { return runs }, get cancels() { return cancels },
    attach: () => ctx.jobs.attachAdmission(agent, admission),
    execution: () => { const outcome = outcomes[0]; if (!outcome || outcome.state === 'not-started' || !outcome.execution) throw new Error('no execution'); return outcome.execution } }
}

describe('exact-owner job admission', () => {
  it('keeps ordinary synchronous starts and ordinary admitted calls usable without an admission port', async () => {
    const f = await fixture()
    const id = f.ctx.jobs.start(f.spec)
    expect(f.runs).toBe(1); expect(f.ctx.jobs.get(id, f.agent.id).status).toBe('running')
    expect(await f.ctx.jobs.startAdmitted(f.spec)).not.toBe(id); expect(f.runs).toBe(2)
  })

  it('refuses synchronous owner bypass, duplicate attachment and attachment over live jobs', async () => {
    const f = await fixture(), off = f.attach()
    expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
    expect(() => f.attach()).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REFUSED' }))
    expect(f.runs).toBe(0); off()
    f.ctx.jobs.start(f.spec)
    expect(() => f.attach()).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REFUSED' }))
  })

  it('issues one id before awaiting, snapshots metadata and invokes the captured starter once', async () => {
    const f = await fixture(), release = barrier<JobAdmissionPermit>()
    f.admission.admit = async (request) => { f.requests.push(request); f.entered.resolve(); return release.promise }
    f.attach(); const pending = f.ctx.jobs.startAdmitted(f.spec); await f.entered.promise
    expect(f.runs).toBe(0); expect(f.ctx.jobs.list(f.agent.id)).toEqual([])
    f.spec.label = 'changed'; f.spec.run = () => { throw new Error('replacement') }
    release.resolve(f.permit); const id = await pending
    expect(id).toBe(f.requests[0]!.id); expect(f.ctx.jobs.get(id, f.agent.id).label).toBe('generated')
    expect(f.runs).toBe(1); f.done.resolve({ status: 'completed' }); await f.execution().joined
  })

  it.each(['abort', 'owner', 'owner-scope', 'detach', 'controller'] as const)('refuses %s while admission waits with no producer entry', async (kind) => {
    const f = await fixture(), release = barrier<JobAdmissionPermit>(), abort = new AbortController()
    f.admission.admit = async () => { f.entered.resolve(); return release.promise }
    const off = f.attach(), pending = f.ctx.jobs.startAdmitted(f.spec, abort.signal)
    const rejected = expect(pending).rejects.toThrow(); await f.entered.promise
    if (kind === 'abort') abort.abort()
    if (kind === 'detach') off()
    if (kind === 'owner') vi.spyOn(f.ctx.agents, 'get').mockReturnValue(undefined)
    if (kind === 'controller') await f.registry.dispose()
    if (kind === 'owner-scope') await f.scope.dispose()
    release.resolve(f.permit); await rejected
    expect(f.runs).toBe(0); expect(f.outcomes).toEqual([{ state: 'not-started' }])
    vi.restoreAllMocks()
  })

  it('counts pending reservations against capacity and retains detached refusal until the pending call retires', async () => {
    const f = await fixture(1), release = barrier<JobAdmissionPermit>()
    f.admission.admit = async () => { f.entered.resolve(); return release.promise }
    const off = f.attach(), pending = f.ctx.jobs.startAdmitted(f.spec)
    const rejected = expect(pending).rejects.toThrow(); await f.entered.promise
    await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_LIMIT_REACHED' })
    off(); expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
    release.resolve(f.permit); await rejected
    expect(f.ctx.jobs.start(f.spec)).toBeTruthy(); expect(f.runs).toBe(1)
  })

  it.each(['before', 'after', 'duplicate', 'deferred', 'wrong-return'] as const)('handles %s starter violations without a second effect', async (kind) => {
    const f = await fixture(); let retained: (() => JobId) | undefined
    f.permit.run = (start) => {
      retained = start
      if (kind === 'before') throw new Error('before')
      if (kind === 'deferred') return brandString<JobId>('not-started')
      const id = start()
      if (kind === 'after') throw new Error('after')
      if (kind === 'duplicate') { try { start() } catch (_refused) { /* Deliberately swallow the second refusal. */ } }
      return kind === 'wrong-return' ? brandString<JobId>('wrong') : id
    }
    f.attach(); await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toThrow()
    expect(() => retained!()).toThrow()
    const started = kind !== 'before' && kind !== 'deferred'
    expect(f.runs).toBe(started ? 1 : 0)
    expect(f.outcomes[0]?.state).toBe(started ? 'unknown' : 'not-started')
    if (started) { expect(f.cancels).toBe(1); await f.execution().joined }
  })

  it('reports unknown when the producer itself throws after an effect without returning hooks', async () => {
    const f = await fixture(); let effects = 0
    f.spec.run = () => { effects++; throw new Error('effect already occurred') }
    const off = f.attach()
    await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
    expect(effects).toBe(1); expect(f.outcomes).toEqual([{ state: 'unknown' }]); off()
    expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
  })

  it('captures an immediately completed producer before registration observers react and includes final pump output', async () => {
    const f = await fixture(); let reads = 0
    f.spec.output = [{ read(from) { reads++; return { text: reads === 2 ? 'final' : '', nextOffset: from + (reads === 2 ? 5 : 0), lossy: false } } }]
    f.done.resolve({ status: 'completed', result: 'actual' }); f.attach()
    const id = await f.ctx.jobs.startAdmitted(f.spec)
    await expect(f.execution().joined).resolves.toMatchObject({ result: 'actual' })
    expect(reads).toBe(2); expect(f.ctx.jobs.read(id, f.agent.id).chunks[0]?.text).toBe('final')
  })

  it('retains raw completion after throwing teardown cancellation force-fails the record', async () => {
    const f = await fixture()
    f.spec.run = () => ({ done: f.done.promise, cancel() { throw new Error('cannot cancel') } })
    f.attach(); await f.ctx.jobs.startAdmitted(f.spec)
    const execution = f.execution(); let joined = false
    const outcome = execution.joined.catch(error => error).then((result) => { joined = true; return result })
    const disposal = f.scope.dispose(); await tick()
    expect(joined).toBe(false); expect(f.ctx.jobs.list(f.agent.id)[0]?.status).toBe('failed')
    f.done.resolve({ status: 'completed' })
    expect(await outcome).toMatchObject({ code: 'JOB_START_UNKNOWN' }); await disposal
  })

  it('a rejected producer or failed output source cannot become a successful raw join', async () => {
    const f = await fixture(); f.spec.output = [{ read() { throw new Error('stream lost') } }]
    f.attach(); await f.ctx.jobs.startAdmitted(f.spec); f.done.resolve({ status: 'completed' })
    await expect(f.execution().joined).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
  })

  it('abort during synchronous registration keeps captured work and reports unknown', async () => {
    const f = await fixture(), abort = new AbortController()
    f.ctx.jobs.events.subscribe({ owners: 'all' }, (event) => { if (event.type === 'registered') abort.abort() })
    f.attach(); await expect(f.ctx.jobs.startAdmitted(f.spec, abort.signal)).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
    expect(f.outcomes[0]?.state).toBe('unknown'); expect(f.cancels).toBe(1)
    await f.execution().joined
  })
  it('rejects an asynchronous guard and prevents its deferred starter from producing an effect', async () => {
    const f = await fixture(), release = barrier()
    // @ts-expect-error Deliberately violates the synchronous typed port to exercise retained starter refusal.
    f.permit.run = async (start) => { await release.promise; return start() }
    f.attach(); await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_ADMISSION_REFUSED' })
    release.resolve(); await tick()
    expect(f.runs).toBe(0); expect(f.outcomes).toEqual([{ state: 'not-started' }])
  })

  it('a force-failed record cannot bypass a held actual final pump join', async () => {
    const f = await fixture(), release = barrier(), entered = barrier()
    pumpControl.hold = release.promise; pumpControl.entered = () => entered.resolve()
    onTestFinished(() => { release.resolve(); pumpControl.hold = undefined; pumpControl.entered = undefined })
    f.spec.output = [{ read(from) { return { text: '', nextOffset: from, lossy: false } } }]
    f.spec.run = () => ({ done: f.done.promise, cancel() { throw new Error('cancel failed') } })
    f.attach(); await f.ctx.jobs.startAdmitted(f.spec)
    const raw = f.execution().joined.catch(error => error); let joined = false; void raw.then(() => { joined = true })
    f.done.resolve({ status: 'completed' }); await entered.promise
    const disposal = f.scope.dispose(); await tick(); expect(joined).toBe(false)
    release.resolve(); expect(await raw).toMatchObject({ code: 'JOB_START_UNKNOWN' }); await disposal
  })

  it('a managed initiator cannot omit ownership to use the ordinary path', async () => {
    const f = await fixture(); f.attach()
    const { owner: _owner, ...unowned } = f.spec
    await f.ctx.agents.withInitiator(f.agent, async () => {
      expect(() => f.ctx.jobs.start(unowned)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
      await expect(f.ctx.jobs.startAdmitted(unowned)).rejects.toMatchObject({ code: 'JOB_ADMISSION_REQUIRED' })
    })
    expect(f.runs).toBe(0)
    // The same unowned spec from an ordinary host remains ordinary.
    expect(f.ctx.jobs.start(unowned)).toBeTruthy(); expect(f.runs).toBe(1)
  })

  it('retains raw work after a guard throws after startup and detachment never permits a retry', async () => {
    const f = await fixture(), cancelled = barrier()
    f.spec.run = () => ({ done: f.done.promise, cancel() { cancelled.resolve() } })
    f.permit.run = (start) => { start(); throw new Error('post-start guard failure') }
    const off = f.attach()
    await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
    await cancelled.promise; let joined = false; void f.execution().joined.then(() => { joined = true })
    off(); await tick(); expect(joined).toBe(false)
    expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
    f.done.resolve({ status: 'completed' }); await f.execution().joined
    expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
  })

  it('failed lifecycle recording does not block ordinary status but refuses a successful raw join', async () => {
    const f = await fixture()
    vi.spyOn(f.agent.session, 'append').mockImplementation(() => { throw new Error('generated recording failure') })
    onTestFinished(() => { vi.restoreAllMocks() })
    f.attach(); const id = await f.ctx.jobs.startAdmitted(f.spec); f.done.resolve({ status: 'completed' })
    await expect(f.execution().joined).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
    expect(f.ctx.jobs.get(id, f.agent.id).status).toBe('completed')
  })

  it('a managed initiator cannot name a different live owner to bypass admission', async () => {
    const f = await fixture(), id = brandString<SessionId>('other')
    const other: Agent = { ...f.agent, id, session: await createDetachedSession(f.ctx, { id }) }
    await registerTestAgent(f.ctx, other); f.attach()
    const spec = { ...f.spec, owner: other.id }
    await f.ctx.agents.withInitiator(f.agent, async () => {
      expect(() => f.ctx.jobs.start(spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
      await expect(f.ctx.jobs.startAdmitted(spec)).rejects.toMatchObject({ code: 'JOB_ADMISSION_REQUIRED' })
    })
    expect(f.runs).toBe(0)
  })

  it('captures the actual done promise and cancel method before any registration observer can replace them', async () => {
    const f = await fixture(); let cancelled = 0
    const hooks = { done: f.done.promise, cancel() { cancelled++ } }
    f.spec.run = () => hooks
    f.ctx.jobs.events.subscribe({ owners: 'all' }, (event) => {
      if (event.type !== 'registered') return
      hooks.done = Promise.resolve({ status: 'completed' })
      hooks.cancel = () => { throw new Error('replacement cancel') }
    })
    f.attach(); await f.ctx.jobs.startAdmitted(f.spec)
    let joined = false; void f.execution().joined.then(() => { joined = true }); await tick()
    expect(joined).toBe(false)
    f.execution().cancel(); expect(cancelled).toBe(1)
    f.done.resolve({ status: 'completed' }); await f.execution().joined
  })

  it('a throwing accounting handoff after startup reports unknown and keeps the actual join', async () => {
    const f = await fixture()
    f.permit.complete = (outcome) => { f.outcomes.push(outcome); throw new Error('handoff failed') }
    f.attach(); await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_START_UNKNOWN' })
    expect(f.runs).toBe(1); expect(f.cancels).toBe(1); await f.execution().joined
  })

})

it('only known ordinary capacity refusal permits fallback; producer entry is unknown', async () => {
  const f = await fixture(1)
  f.ctx.jobs.start(f.spec)
  await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_LIMIT_REACHED', ordinaryNoEffect: true })
  f.done.resolve({ status: 'completed' }); await tick()
  let effects = 0
  await expect(f.ctx.jobs.startAdmitted({ ...f.spec, run() { effects++; throw new Error('entered before failure') } }))
    .rejects.toMatchObject({ code: 'JOB_START_UNKNOWN', ordinaryNoEffect: false })
  expect(effects).toBe(1)
})

it('managed capacity refusal never permits foreground fallback', async () => {
  const f = await fixture(1); f.attach(); await f.ctx.jobs.startAdmitted(f.spec)
  await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_LIMIT_REACHED', ordinaryNoEffect: false })
})

it('an ordinary controller does not satisfy managed completion admission', async () => {
  const f = await fixture()
  // Remove the completion provider with its owning registry; use a fresh registry
  // whose sole controller deliberately implements only the ordinary handshake.
  await f.registry.dispose(); await f.ctx.plugin(LocalJobRegistry, {})
  f.ctx.jobs.attachController('ordinary-only'); f.attach()
  await expect(f.ctx.jobs.startAdmitted(f.spec)).rejects.toMatchObject({ code: 'JOB_ADMISSION_REFUSED' })
  expect(f.runs).toBe(0)
})

function retainedMap(registry: object, key: string): Map<object, object> {
  const value: unknown = Reflect.get(registry, key)
  if (!(value instanceof Map)) throw new Error('expected the owning registry map')
  return value
}

it('retires completed removed receipts repeatedly, but retains unknown receipts until the owner joins disposal', async () => {
  const f = await fixture(); f.attach()
  f.admission.publishCompletion = async request => ({ state: 'durable', id: request.id,
    completionMessageId: request.completionMessageId, disposition: 'collected', evidenceSeq: SessionSeq(1), throughSeq: SessionSeq(1) })
  for (let i = 0; i < 5; i++) {
    const raw = barrier<JobOutcome>()
    const id = await f.ctx.jobs.startAdmitted({ ...f.spec, run: () => ({ done: raw.promise, cancel: () => raw.resolve({ status: 'killed' }) }) })
    raw.resolve({ status: 'completed' }); await f.requests.at(-1)!.completion.receipt; await tick()
    expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(1)
    f.ctx.jobs.remove(id, f.agent.id)
    expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(0)
    expect(() => f.ctx.jobs.get(id, f.agent.id)).toThrow(expect.objectContaining({ code: 'JOB_NOT_FOUND' }))
  }
  f.admission.publishCompletion = async request => ({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId })
  const id = await f.ctx.jobs.startAdmitted(f.spec)
  f.done.resolve({ status: 'completed' }); await f.requests.at(-1)!.completion.receipt; await tick()
  f.ctx.jobs.remove(id, f.agent.id)
  expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(1)
  await f.scope.dispose()
  expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(0)
  expect(retainedMap(f.ctx.jobs, 'admissions').size).toBe(0)
})

it('does not retire a removed managed receipt while its selected controller remains unjoined', async () => {
  const f = await fixture(), release = barrier(), observed = barrier()
  // The fixture's controller calls this port; hold its actual receipt return.
  f.admission.publishCompletion = async (request) => {
    observed.resolve(); await release.promise
    return { state: 'durable', id: request.id, completionMessageId: request.completionMessageId,
      disposition: 'collected', evidenceSeq: SessionSeq(1), throughSeq: SessionSeq(1) }
  }
  f.attach(); const id = await f.ctx.jobs.startAdmitted(f.spec)
  f.done.resolve({ status: 'completed' }); await observed.promise
  f.ctx.jobs.remove(id, f.agent.id)
  expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(1)
  let disposed = false
  const disposal = f.scope.dispose().then(() => { disposed = true })
  await tick(); expect(disposed).toBe(false)
  release.resolve(); await disposal
  expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(0)
})

it('releases retained Agent and admission references across repeated owner lifecycles', async () => {
  const f = await fixture()
  for (let i = 0; i < 4; i++) {
    const scope = f.ctx.plugin(() => {}), id = brandString<SessionId>(`retired-owner-${i}`)
    const session = await createDetachedSession(f.ctx, { id })
    const agent: Agent = { ...f.agent, id, session, ctx: scope.ctx }
    const registration = registerTestAgent(f.ctx, agent); await registration
    f.ctx.jobs.attachAdmission(agent, f.admission)
    const raw = barrier<JobOutcome>()
    await f.ctx.jobs.startAdmitted({ ...f.spec, owner: id,
      run: () => ({ done: raw.promise, cancel: () => raw.resolve({ status: 'killed' }) }) })
    raw.resolve({ status: 'completed' }); await f.requests.at(-1)!.completion.receipt
    expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(1)
    await scope.dispose(); await registration()
    expect(retainedMap(f.ctx.jobs, 'completions').size).toBe(0)
    expect(retainedMap(f.ctx.jobs, 'admissions').size).toBe(0)
    expect(f.ctx.jobs.list(id)).toEqual([])
  }
})


it('preserves attached descriptions and detach without releasing the retained raw join', async () => {
  const f = await fixture(); f.attach()
  const id = await f.ctx.jobs.startAdmitted({ ...f.spec, description: '  visible heading  ', attached: true })
  expect(f.ctx.jobs.get(id, f.agent.id)).toMatchObject({ description: 'visible heading', attached: true })
  let joined = false
  void f.execution().joined.then(() => { joined = true })
  f.ctx.jobs.detach(id, f.agent.id)
  expect(f.ctx.jobs.get(id, f.agent.id).attached).toBeUndefined()
  await tick(); expect(joined).toBe(false)
  expect(() => f.ctx.jobs.start(f.spec)).toThrow(expect.objectContaining({ code: 'JOB_ADMISSION_REQUIRED' }))
  f.done.resolve({ status: 'completed' }); await f.execution().joined
  expect(joined).toBe(true)
  expect(f.ctx.jobs.get(id, f.agent.id).description).toBe('visible heading')
})
