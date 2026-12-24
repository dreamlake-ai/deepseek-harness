import { Context, type Events } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createUserMessage, LlmAdapter } from '@deepseek-ai/dsh-llm'
import type { GenerateOptions, StreamChunk, ToolCallId } from '@deepseek-ai/dsh-llm'
import type { SessionId } from '@deepseek-ai/dsh-session'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import { defineTool, type ToolRunContext } from '@deepseek-ai/dsh-tools'
import { expect, it, onTestFinished, vi } from 'vitest'

type Reservation = Parameters<Events['tools/result-reserved']>[0]
function gate() {
  let resolve = () => {}
  const promise = new Promise<void>((done) => { resolve = done })
  return { promise, resolve }
}
class Adapter extends LlmAdapter {
  calls = 0
  override resolveModel(provider: string, id: string) { return Promise.resolve({ provider, id, name: id }) }
  async *stream(_options: GenerateOptions): AsyncIterable<StreamChunk> {
    if (++this.calls === 1) {
      for (const [index, id] of ['first', 'second'].entries()) {
        yield { type: 'block-start', index, blockType: 'tool-call' }
        yield { type: 'block-end', index, block: { type: 'tool-call', id: brandString<ToolCallId>(id), name: 'generated', arguments: '{}' } }
      }
      yield { type: 'finish', reason: { kind: 'tool-calls' } }
    } else yield { type: 'finish', reason: { kind: 'stop' } }
  }
}
async function fixture(body: (exec: ToolRunContext) => Promise<string>) {
  const ctx = new Context(), adapter = new Adapter()
  onTestFinished(async () => { vi.restoreAllMocks(); await ctx.fiber.dispose() })
  await mountAgentLoopTestDependencies(ctx); await ctx.plugin(AgentLoop, {})
  ctx.llm.registerAdapter(['generated'], adapter)
  ctx.tools.register(defineTool({ name: 'generated', description: 'fixture', parameters: {}, isConcurrencySafe: () => true,
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] },
    execute(_args, exec) { return body(exec) } }))
  const agent = await ctx.agentLoop.create(brandString<SessionId>('reserved-result'), { provider: 'generated', model: 'fixture' })
  const reservations: Reservation[] = []
  ctx.on('tools/result-reserved', (r) => { reservations.push(r) })
  return { ctx, agent, reservations, async run() {
    agent.followup(createUserMessage({ content: [{ type: 'text', text: 'generated input' }], source: { kind: 'user' } }))
    await agent.whenIdle()
    return agent.session.snapshotEvents().filter(e => e.type === 'tool/result')
  } }
}
it('reserves before parallel bodies and commits exact IDs in model order', async () => {
  const first = gate(), second = gate(), both = gate(); let starts = 0
  const f = await fixture(async (exec) => {
    expect(f.reservations.some(r => r.callId === exec.callId)).toBe(true)
    if (++starts === 2) both.resolve()
    await (exec.callId === 'first' ? first.promise : second.promise)
    return exec.callId
  })
  const run = f.run(); await both.promise; second.resolve(); await Promise.resolve(); first.resolve()
  const results = await run
  expect(results.map(r => r.data.message.toolCallId)).toEqual(['first', 'second'])
  expect(results.map(r => r.data.message.id)).toEqual(f.reservations.map(r => r.messageId))
  expect(new Set(f.reservations.map(r => r.messageId)).size).toBe(2)
  expect(f.reservations.every(r => Object.isFrozen(r) && r.agent === f.agent && r.session === f.agent.session)).toBe(true)
  expect(results.map(r => r.data.message.content)).toEqual(['first', 'second'].map(text => [{ type: 'text', text }]))
})
it.each(['denied', 'aborted'] as const)('preserves reserved IDs for %s bodies that never start', async (mode) => {
  let starts = 0
  const f = await fixture(async () => { starts++; return 'unexpected' })
  f.ctx.on('tools/pre-execute', async (_exec, next) => {
    if (mode === 'denied') return { kind: 'deny', reason: 'fixture policy' }
    f.agent.cancel({ kind: 'user' }); return next()
  })
  const results = await f.run()
  expect(starts).toBe(0); expect(results).toHaveLength(2)
  expect(results.every(r => r.data.message.isError)).toBe(true)
  expect(results.map(r => r.data.message.id)).toEqual(f.reservations.map(r => r.messageId))
})
it('contains observation failures without treating them as admission vetoes', async () => {
  let starts = 0
  const f = await fixture(async () => { starts++; return 'ordinary' })
  f.ctx.on('tools/result-reserved', () => { throw new Error('observer failed') })
  const results = await f.run()
  expect(starts).toBe(2); expect(results.every(r => !r.data.message.isError)).toBe(true)
})
it.each(['before', 'after'] as const)('live recovery retains identity when result append throws %s commit', async (when) => {
  let starts = 0, failed = false
  const f = await fixture(async () => { starts++; return 'ordinary' }), append = f.agent.session.append.bind(f.agent.session)
  vi.spyOn(f.agent.session, 'append').mockImplementation((...args) => {
    if (args[0] === 'tool/result' && !failed) {
      failed = true
      if (when === 'after') Reflect.apply(append, f.agent.session, args)
      throw new Error('generated append failure')
    }
    return Reflect.apply(append, f.agent.session, args)
  })
  const results = await f.run()
  expect(results).toHaveLength(2); expect(starts).toBe(2)
  for (const result of results) {
    expect(result.data.message.id).toBe(f.reservations.find(r => r.callId === result.data.message.toolCallId)?.messageId)
  }
  expect(results[0]?.data.message.isError).toBe(when === 'before')
})
it('does not publish reservations for an unlogged service invocation', async () => {
  const f = await fixture(async () => 'ordinary')
  await f.ctx.tools.execute({ calls: [{ type: 'tool-call', id: brandString<ToolCallId>('outside'), name: 'generated', arguments: '{}' }], signal: new AbortController().signal })
  expect(f.reservations).toEqual([])
})
