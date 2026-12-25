import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { type ToolCallId } from '@deepseek-ai/dsh-llm'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { executeToolFixture } from '@deepseek-ai/dsh-tool-testkit'
import Tools, { defineTool, type ToolRunContext } from '@deepseek-ai/dsh-tools'
import { expect, it, onTestFinished } from 'vitest'

const gate = () => {
  const { promise, resolve } = Promise.withResolvers<undefined>()
  return { promise, resolve: () => { resolve(undefined) } }
}
async function fixture(body: (exec: ToolRunContext) => Promise<string>) {
  const ctx = new Context(); onTestFinished(() => ctx.fiber.dispose())
  await ctx.plugin(PersistedSessionDataService); await ctx.plugin(SessionProjectionRegistry)
  await ctx.plugin(SystemPrompt); await ctx.plugin(Tools); await ctx.plugin(NativeToolRegistry)
  ctx.tools.register(defineTool({ name: 'fixture', description: '', parameters: {}, output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] }, execute(_args, exec) { return body(exec) } }))
  return { ctx, run: (signal = new AbortController().signal) => executeToolFixture(ctx, { name: 'fixture', arguments: {}, callId: brandString<ToolCallId>('fixture-call'), signal }) }
}
it('keeps ordinary tool results unchanged without admission listeners', async () => {
  const f = await fixture(async () => 'exact')
  expect(await f.run()).toMatchObject({ isError: false, content: [{ type: 'text', text: 'exact' }] })
})
it('waits for final admission after outer wrappers and starts exactly once', async () => {
  const reached = gate(), release = gate(); const calls: string[] = []
  const f = await fixture(async () => { calls.push('body'); return 'value' })
  f.ctx.on('tools/execute', async (_exec, next) => { calls.push('wrapper'); return next() })
  f.ctx.on('tools/dispatch-admission', async (_exec, install) => { calls.push('admission'); install({ run(start) { calls.push('guard'); return start() }, dispose() { calls.push('dispose') } }); reached.resolve(); await release.promise })
  const running = f.run(); await reached.promise; expect(calls).toEqual(['wrapper', 'admission'])
  release.resolve(); expect(await running).toMatchObject({ isError: false })
  expect(calls).toEqual(['wrapper', 'admission', 'guard', 'body', 'dispose'])
})
it.each(['caller', 'guard'] as const)('refuses %s cancellation during admission with the before-dispatch code', async (source) => {
  const reached = gate(), release = gate(), caller = new AbortController(), guard = new AbortController(); let effects = 0
  const f = await fixture(async () => { effects++; return 'value' })
  f.ctx.on('tools/dispatch-admission', async (_exec, install) => { install({ signal: guard.signal, run: start => start() }); reached.resolve(); await release.promise })
  const running = f.run(caller.signal); await reached.promise
  ;(source === 'caller' ? caller : guard).abort(); release.resolve()
  expect(await running).toMatchObject({ isError: true, error: { info: { code: 'ABORTED_BEFORE_DISPATCH' } } })
  expect(effects).toBe(0)
})
it('refuses a final guard after another guard has entered without running the body', async () => {
  let effects = 0, disposed = 0
  const f = await fixture(async () => { effects++; return 'value' })
  f.ctx.on('tools/dispatch-admission', (_exec, install) => {
    install({ run: start => start(), dispose() { disposed++ } })
    install({ run() { throw new Error('refused') }, dispose() { disposed++ } })
  })
  expect(await f.run()).toMatchObject({ isError: true }); expect(effects).toBe(0); expect(disposed).toBe(2)
})
it('retains a started body and its cancellation join when the guard throws afterward', async () => {
  const started = gate(), release = gate(); let signal: AbortSignal | undefined, disposed = false, ended = false
  const f = await fixture(async (exec) => { signal = exec.signal; started.resolve(); await release.promise; ended = true; return 'value' })
  f.ctx.on('tools/dispatch-admission', (_exec, install) => { install({ run(start) { start(); throw new Error('guard after body') }, dispose() { expect(ended).toBe(true); disposed = true } }) })
  let done = false; const running = f.run().then((value) => { done = true; return value })
  await started.promise; expect(signal?.aborted).toBe(true); expect(done).toBe(false); expect(disposed).toBe(false)
  release.resolve(); const result = await running
  expect(result).toMatchObject({ isError: true }); expect(JSON.stringify(result)).not.toContain('ABORTED_BEFORE_DISPATCH'); expect(disposed).toBe(true)
})
it('joins a successful body after caller cancellation and reports after-dispatch abortion', async () => {
  const started = gate(), release = gate(), caller = new AbortController(); let disposed = false
  const f = await fixture(async () => { started.resolve(); await release.promise; return 'value' })
  f.ctx.on('tools/dispatch-admission', (_exec, install) => { install({ run: start => start(), dispose() { disposed = true } }) })
  let done = false; const running = f.run(caller.signal).then((value) => { done = true; return value })
  await started.promise; caller.abort(); await Promise.resolve(); expect(done).toBe(false); expect(disposed).toBe(false)
  release.resolve(); expect(await running).toMatchObject({ isError: true, error: { info: { code: 'ABORTED' } } }); expect(disposed).toBe(true)
})
it('rejects duplicate and retained starters without a second tool effect', async () => {
  let effects = 0, retained: (() => unknown) | undefined
  const f = await fixture(async () => { effects++; return 'value' })
  f.ctx.on('tools/dispatch-admission', (_exec, install) => { install({ run(start) { retained = start; start(); return start() } }) })
  expect(await f.run()).toMatchObject({ isError: true, error: { info: { code: 'DISPATCH_ADMISSION_INVALID' } } })
  expect(effects).toBe(1); expect(() => retained!()).toThrow(); expect(effects).toBe(1)
})
it('joins listeners even when another admission listener rejects', async () => {
  const reached = gate(), release = gate(); let effects = 0, disposed = false
  const f = await fixture(async () => { effects++; return 'value' })
  f.ctx.on('tools/dispatch-admission', (_exec, install) => { install({ run: start => start(), dispose() { disposed = true } }); throw new Error('denied') })
  f.ctx.on('tools/dispatch-admission', async () => { reached.resolve(); await release.promise })
  const running = f.run(); await reached.promise; expect(disposed).toBe(false)
  release.resolve(); expect(await running).toMatchObject({ isError: true }); expect(effects).toBe(0); expect(disposed).toBe(true)
})


it('preserves the ordinary dispatch signal identity without installed guards', async () => {
  let wrapperSignal: AbortSignal | undefined, actualSignal: AbortSignal | undefined
  const f = await fixture(async (exec) => { actualSignal = exec.signal; return 'ordinary' })
  f.ctx.on('tools/execute', (exec, next) => { wrapperSignal = exec.signal; return next() })
  await f.run()
  expect(actualSignal).toBe(wrapperSignal)
})
