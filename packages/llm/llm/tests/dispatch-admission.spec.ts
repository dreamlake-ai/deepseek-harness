import { Context } from '@deepseek-ai/cordis'
import { describe, expect, it, onTestFinished } from 'vitest'
import LlmRuntime, { DispatchAdmissionError, LlmAdapter, createUserMessage, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm'

const finish: StreamChunk = { type: 'finish', reason: { kind: 'stop' } }
const gate = () => {
  const { promise, resolve } = Promise.withResolvers<undefined>()
  return { promise, resolve: () => { resolve(undefined) } }
}
async function collect(stream: AsyncIterable<StreamChunk>) {
  const chunks: StreamChunk[] = []
  for await (const chunk of stream) chunks.push(chunk)
  return chunks
}
async function fixture(adapter: LlmAdapter) {
  const ctx = new Context()
  onTestFinished(() => ctx.fiber.dispose())
  await ctx.plugin(LlmRuntime)
  ctx.llm.registerAdapter(['fixture'], adapter)
  return { ctx, run: (signal?: AbortSignal) => collect(ctx.llm.stream({ provider: 'fixture', model: 'fixture', messages: [], ...(signal ? { signal } : {}) })) }
}

// These guards deliberately violate the typed synchronous contract at a plugin boundary.
describe('one-shot dispatch ownership', () => {
  it('preserves exact result and joins each disposer once', async () => {
    const admission = LlmRuntime.createDispatchAdmission(), result = Promise.resolve({ value: 1 })
    let disposed = 0
    admission.install({ run: start => start(), dispose() { disposed++ } })
    expect(admission.run(() => result)).toBe(result)
    await result
    await admission.dispose(); await admission.dispose()
    expect(disposed).toBe(1)
    expect(() => admission.run(() => result)).toThrow(DispatchAdmissionError)
    expect(() => { admission.install({ run: start => start() }) }).toThrow(DispatchAdmissionError)
  })
  it('refuses deferred use and joins its asynchronous guard without any effect', async () => {
    const admission = LlmRuntime.createDispatchAdmission(), release = gate()
    let effects = 0, lateError: unknown
    admission.install({
      // @ts-expect-error An asynchronous guard cannot preserve arbitrary T.
      async run(start) {
        await release.promise
        try { return start() } catch (error) { lateError = error }
      },
    })
    expect(() => admission.run(() => ++effects)).toThrow(DispatchAdmissionError)
    let joined = false
    const disposal = admission.dispose().then(() => { joined = true })
    await Promise.resolve(); expect(joined).toBe(false)
    release.resolve(); await disposal
    expect(lateError).toBeInstanceOf(DispatchAdmissionError)
    expect(effects).toBe(0)
  })
  it('refuses duplicate use even if the guard swallows its error', async () => {
    const admission = LlmRuntime.createDispatchAdmission(); let effects = 0
    admission.install({ run(start) {
      const value = start()
      try { start() } catch (_duplicateRefusal) { /* The owner must retain this violation. */ }
      return value
    } })
    expect(() => admission.run(() => ++effects)).toThrow(expect.objectContaining({ effectStarted: true }))
    expect(effects).toBe(1); await admission.dispose()
  })
  it('closes retained starters and rejects replaced return values after one effect', async () => {
    const admission = LlmRuntime.createDispatchAdmission(); let saved: (() => unknown) | undefined, effects = 0
    admission.install({ run(start) { saved = start; return start() } })
    expect(admission.run(() => ++effects)).toBe(1)
    expect(() => saved!()).toThrow(DispatchAdmissionError)
    expect(effects).toBe(1); await admission.dispose()
    const replacement = LlmRuntime.createDispatchAdmission()
    replacement.install({
      // @ts-expect-error Deliberately replacing the starter's T is not a valid guard.
      run(start) { start(); return 'replacement' },
    })
    expect(() => replacement.run(() => ++effects)).toThrow(expect.objectContaining({ effectStarted: true }))
    expect(effects).toBe(2); await replacement.dispose()
  })
})

describe('final model admission', () => {
  it('keeps ordinary streaming unchanged without listeners', async () => {
    const f = await fixture(new class extends LlmAdapter { async * stream() { yield finish } }())
    expect(await f.run()).toEqual([finish])
  })
  it('waits for every listener before the stream and lazy first next enter the guard', async () => {
    const release = gate(), entered = gate(), calls: string[] = []
    const f = await fixture(new class extends LlmAdapter {
      stream() {
        calls.push('stream')
        return (async function* () { calls.push('first-next'); yield finish })()
      }
    }())
    f.ctx.on('llm/dispatch-admission', async (_options, install) => {
      install({ run(start) { calls.push('guard'); const value = start(); calls.push('guard-return'); return value }, dispose() { calls.push('dispose') } })
      entered.resolve(); await release.promise
    })
    const running = f.run(); await entered.promise
    expect(calls).toEqual([])
    release.resolve(); expect(await running).toEqual([finish])
    expect(calls).toEqual(['guard', 'stream', 'first-next', 'guard-return', 'dispose'])
  })
  it('joins other admission listeners and disposes guards when one refuses', async () => {
    const release = gate(), entered = gate(); let calls = 0, disposed = 0
    const f = await fixture(new class extends LlmAdapter { async * stream() { calls++; yield finish } }())
    f.ctx.on('llm/dispatch-admission', (_o, install) => { install({ run: start => start(), dispose() { disposed++ } }); throw new Error('refused') })
    f.ctx.on('llm/dispatch-admission', async () => { entered.resolve(); await release.promise })
    let done = false; const running = f.run().then((value) => { done = true; return value })
    await entered.promise; expect(done).toBe(false); expect(disposed).toBe(0)
    release.resolve(); expect((await running).some(chunk => chunk.type === 'finish' && chunk.reason.kind === 'error')).toBe(true)
    expect(calls).toBe(0); expect(disposed).toBe(1)
  })
  it.each(['caller', 'guard'] as const)('refuses %s cancellation during admission before any adapter effect', async (source) => {
    const release = gate(), entered = gate(), caller = new AbortController(), guard = new AbortController(); let calls = 0
    const f = await fixture(new class extends LlmAdapter { stream() { calls++; return (async function* () { yield finish })() } }())
    f.ctx.on('llm/dispatch-admission', async (_o, install) => { install({ signal: guard.signal, run: start => start() }); entered.resolve(); await release.promise })
    const running = f.run(caller.signal); await entered.promise
    ;(source === 'caller' ? caller : guard).abort(new Error('revoked'))
    release.resolve(); await running; expect(calls).toBe(0)
  })
  it('rechecks authority after adapter preparation and outer checkpoint awaits', async () => {
    const release = gate(), entered = gate(), caller = new AbortController(); let calls = 0
    const adapter = new class extends LlmAdapter {
      override async prepareCall(provider: string, model: string, signal?: AbortSignal) {
        entered.resolve(); await release.promise
        return super.prepareCall(provider, model, signal)
      }
      async * stream() { calls++; yield finish }
    }()
    const f = await fixture(adapter)
    f.ctx.on('llm/dispatch-admission', (_o, install) => { install({ run: start => start() }) })
    const running = f.run(caller.signal); await entered.promise; caller.abort(); release.resolve(); await running
    expect(calls).toBe(0)
    const checkpoint = gate(), reached = gate(), secondCaller = new AbortController()
    f.ctx.on('llm/stream', async function* (_o, next) { reached.resolve(); await checkpoint.promise; yield* next() })
    const second = f.run(secondCaller.signal); await reached.promise; secondCaller.abort(); checkpoint.resolve(); await second
    expect(calls).toBe(0)
  })
  it('joins started lazy work and iterator cleanup before reporting a guard throw', async () => {
    const release = gate(), cleanup = gate(), started = gate(), returning = gate(); const calls: string[] = []
    let actualSignal: AbortSignal | undefined
    const f = await fixture(new class extends LlmAdapter {
      async * stream(options: GenerateOptions) {
        actualSignal = options.signal; calls.push('started'); started.resolve()
        try { await release.promise; yield finish }
        finally { calls.push('return'); returning.resolve(); await cleanup.promise; calls.push('joined') }
      }
    }())
    f.ctx.on('llm/dispatch-admission', (_o, install) => { install({ run(start) { start(); throw new Error('after start') }, dispose() { calls.push('disposed') } }) })
    let done = false; const running = f.run().then((value) => { done = true; return value })
    await started.promise; expect(actualSignal?.aborted).toBe(true); expect(done).toBe(false)
    release.resolve(); await returning.promise; expect(done).toBe(false); expect(calls).not.toContain('disposed')
    cleanup.resolve(); const chunks = await running
    expect(chunks.some(chunk => chunk.type === 'finish' && chunk.reason.kind === 'error')).toBe(true)
    expect(calls).toEqual(['started', 'return', 'joined', 'disposed'])
  })
  it('joins an async guard that starts immediately but cannot preserve the promise result', async () => {
    const release = gate(); let effects = 0
    const admission = LlmRuntime.createDispatchAdmission()
    admission.install({
      // @ts-expect-error Async wrapping changes the exact starter result.
      async run(start) { const result = start(); await release.promise; return result },
    })
    const work = Promise.resolve('owned')
    expect(() => admission.run(() => { effects++; return work })).toThrow(expect.objectContaining({ effectStarted: true }))
    release.resolve(); await work; await admission.dispose(); expect(effects).toBe(1)
  })
  it('collects a fresh guard for every outer middleware retry', async () => {
    let admissions = 0, effects = 0
    const f = await fixture(new class extends LlmAdapter { async * stream() { effects++; yield finish } }())
    f.ctx.on('llm/dispatch-admission', (_o, install) => { admissions++; install({ run: start => start() }) })
    let retried = false
    f.ctx.on('llm/stream', async function* (options, next) { yield* next(); if (!retried) { retried = true; yield* f.ctx.llm.stream(options) } })
    expect(await f.run()).toEqual([finish, finish]); expect(admissions).toBe(2); expect(effects).toBe(2)
  })
  it('joins iterator return before disposing guards on early consumer return', async () => {
    const cleanup = gate(), returning = gate(); let disposed = false
    const f = await fixture(new class extends LlmAdapter {
      async * stream() {
        try { yield finish; yield finish }
        finally { returning.resolve(); await cleanup.promise }
      }
    }())
    f.ctx.on('llm/dispatch-admission', (_o, install) => { install({ run: start => start(), dispose() { disposed = true } }) })
    const iterator = f.ctx.llm.stream({ provider: 'fixture', model: 'fixture', messages: [] })[Symbol.asyncIterator]()
    await iterator.next(); const done = iterator.return!(); await returning.promise; expect(disposed).toBe(false)
    cleanup.resolve(); await done; expect(disposed).toBe(true)
  })
})


describe('admission boundary lifecycle', () => {
  it('removes a disposed listener before the next invocation', async () => {
    let guards = 0, disposals = 0
    const f = await fixture(new class extends LlmAdapter { async * stream() { yield finish } }())
    const remove = f.ctx.on('llm/dispatch-admission', (_o, install) => { install({ run(start) { guards++; return start() }, dispose() { disposals++ } }) })
    await f.run(); remove(); await f.run()
    expect(guards).toBe(1); expect(disposals).toBe(1)
  })
  it('keeps final guarded options frozen and joins synchronous first-next failure', async () => {
    let observed: GenerateOptions | undefined, returned = 0, disposed = 0
    const f = await fixture(new class extends LlmAdapter {
      stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        observed = options
        return { [Symbol.asyncIterator]() { return { next() { throw new Error('first-next') }, async return() { returned++; return { done: true, value: undefined } } } } }
      }
    }())
    f.ctx.on('llm/dispatch-admission', (options, install) => {
      Object.freeze(options)
      install({ run: start => start(), dispose() { disposed++ } })
    })
    const chunks = await f.run()
    expect(Object.isFrozen(observed)).toBe(true)
    expect(observed?.signal?.aborted).toBe(true)
    expect(returned).toBe(1); expect(disposed).toBe(1)
    expect(chunks).toMatchObject([{ type: 'finish', reason: { kind: 'error' } }])
  })
  it('does not certify a swallowed starter throw or call another effect', async () => {
    const admission = LlmRuntime.createDispatchAdmission(); let effects = 0
    admission.install({ run(start) {
      try { return start() } catch (_startedFailure) { return undefined as never }
    } })
    expect(() => admission.run(() => { effects++; throw new Error('started') })).toThrow(expect.objectContaining({ effectStarted: true }))
    expect(effects).toBe(1); await admission.dispose()
  })
  it('joins every disposer even when one rejects', async () => {
    const admission = LlmRuntime.createDispatchAdmission(), release = gate(); let secondJoined = false
    admission.install({ run: start => start(), dispose() { throw new Error('dispose failed') } })
    admission.install({ run: start => start(), async dispose() { await release.promise; secondJoined = true } })
    admission.run(() => 'value')
    const disposal = admission.dispose(); const failure = expect(disposal).rejects.toThrow('dispose failed')
    await Promise.resolve(); expect(secondJoined).toBe(false)
    release.resolve(); await failure; expect(secondJoined).toBe(true)
  })
})


it('refuses late caller cancellation while a listener waits without installing a guard', async () => {
  const entered = gate(), release = gate(), caller = new AbortController()
  let streams = 0, firstReads = 0
  const f = await fixture(new class extends LlmAdapter {
    stream() {
      streams++
      return (async function* () { firstReads++; yield finish })()
    }
  }())
  f.ctx.on('llm/dispatch-admission', async () => { entered.resolve(); await release.promise })
  const running = f.run(caller.signal)
  await entered.promise; caller.abort(new Error('late revoke')); release.resolve()
  await running
  expect(streams).toBe(0); expect(firstReads).toBe(0)
})


it.each([false, true])('fits output before admission and preserves lowered finish metadata (guarded=%s)', async (guarded) => {
  let observed: GenerateOptions | undefined
  const f = await fixture(new class extends LlmAdapter {
    override resolveModel(provider: string, model: string) {
      return Promise.resolve({ provider, id: model, name: model, context: { contextWindow: 10_000 } })
    }
    async * stream(options: GenerateOptions) {
      observed = options
      yield { type: 'finish' as const, reason: { kind: 'max-tokens' as const } }
    }
  }())
  let admitted: GenerateOptions | undefined
  f.ctx.on('llm/dispatch-admission', (options, install) => {
    admitted = options
    expect(options.maxTokens).toBeGreaterThan(0)
    expect(options.maxTokens).toBeLessThan(4_000)
    if (guarded) install({ run: start => start() })
  })
  const options: GenerateOptions = Object.freeze({ provider: 'fixture', model: 'fixture', maxTokens: 4_000,
    messages: [createUserMessage({ content: [{ type: 'text', text: 'a'.repeat(32_000) }], source: { kind: 'user' } })] })
  const chunks = await collect(f.ctx.llm.stream(options))
  expect(observed?.maxTokens).toBe(admitted?.maxTokens)
  expect(Object.isFrozen(admitted)).toBe(true)
  expect(Object.isFrozen(observed)).toBe(true)
  if (!guarded) expect(observed).toBe(admitted)
  expect(options.maxTokens).toBe(4_000)
  expect(chunks.at(-1)).toEqual({ type: 'finish', reason: { kind: 'max-tokens', maxTokens: observed?.maxTokens } })
})
