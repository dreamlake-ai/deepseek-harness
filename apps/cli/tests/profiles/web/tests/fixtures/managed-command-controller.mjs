/** Generated model/tool behavior inside the supported Web Loader; no provider transport. */
import { writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { LlmAdapter } from '@deepseek-ai/dsh-llm'
import { buildSessionHeader } from '@deepseek-ai/dsh-session'
import { defineTool } from '@deepseek-ai/dsh-tools'
import * as SubagentTool from '@deepseek-ai/dsh-tool-subagent'
import * as ToolControl from '@deepseek-ai/dsh-tool-subagent-control'

export const name = 'managed-command-controller-fixture'
export const inject = ['agents', 'llm', 'sessionPersistence', 'sessions', 'subagents', 'tools', 'workingDirectory']
export function apply(ctx) {
  const sessionId = 'generated-managed-web-root'
  const counts = new Map()
  const firstJoined = Promise.withResolvers()
  let firstOperation
  ctx.on('session/event', (session, event) => {
    if (session.id !== sessionId) return
    if (event.type === 'managed-command/participant' && event.data.phase === 'returned') firstOperation ??= event.data.operationId
    if (event.type === 'managed-command/record' && event.data.op === 'settled'
      && event.data.operationId === firstOperation && event.data.result === 'done') firstJoined.resolve()
  }, { global: true })
  class Generated extends LlmAdapter {
    async resolveModel(provider, model) { return { provider, id: model, name: model } }
    async *stream() {
      const agent = ctx.agents.currentInitiator()
      if (!agent) throw new Error('Generated adapter requires its actual Agent')
      const n = (counts.get(agent.id) ?? 0) + 1; counts.set(agent.id, n)
      if (agent.id === sessionId && n === 2) await firstJoined.promise
      const tool = agent.id === sessionId ? (n === 1 ? 'subagent' : n === 2 ? 'send_message' : undefined) : n === 1 ? 'generated_owned' : undefined
      if (tool) {
        const args = tool === 'subagent' ? JSON.stringify({ name: 'worker', description: 'generated child', prompt: 'generated owned fixture' })
          : tool === 'send_message' ? JSON.stringify({ agent: 'worker', message: 'generated follow-up' }) : '{}'
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: tool, name: tool, argumentsDelta: args }
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: tool, name: tool, arguments: args } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
      } else {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'generated fixture completed' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'generated fixture completed' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }
  }
  ctx.llm.registerAdapter(['generated-managed'], new Generated())
  ctx.tools.register(defineTool({ name: 'generated_owned', description: 'Returns fixed generated fixture data', parameters: {},
    output: { schema: { type: 'string' }, render: (_args, value) => [{ type: 'text', text: value }] }, execute() { return 'owned fixture result' } }))
  let work
  async function initialize() {
  await ctx.plugin(SubagentTool, { provider: 'spawn', maxDepth: 1 })
  await ctx.plugin(ToolControl)
  const log = await ctx.sessionPersistence.create(buildSessionHeader(sessionId, { cwd: process.cwd() }))
  await log.append([{ type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } }, { type: 'turn/end', seq: 1, time: 2, data: { turn: 1, reason: { kind: 'completed' } } }]); await log.close()
  const handle = await ctx.agents.resume({ resumeSessionId: sessionId, agentOptions: { provider: 'generated-managed', model: 'fixture' } })
  await handle.dispose()
  // The first Web restore persists ordinary permission defaults. A second
  // supported restore closes on its marker without introducing fixture rows.
  const restored = await ctx.agents.resume({ resumeSessionId: sessionId, agentOptions: { provider: 'generated-managed', model: 'fixture' } })
  await restored.dispose()
  const stored = await ctx.sessionPersistence.open(sessionId, 'read')
  try {
    const events = (await stored.read()).events
    await writeFile(join(process.env.DSH_HOME, 'managed-fixture-ready.json'), JSON.stringify({ ready: true,
      agentLive: !!ctx.agents.get(sessionId), sessionLive: !!ctx.sessions.get(sessionId),
      markers: events.filter(row => row.type === 'session/end-seed').length, lastType: events.at(-1)?.type }))
  } finally { await stored.close() }
  }
  const receive = message => {
    if (message !== 'roster' || work) return
    work = initialize()
    void work.catch(error => writeFile(join(process.env.DSH_HOME, 'managed-fixture-ready.json'), JSON.stringify({ error: String(error) })))
  }
  ctx.effect(() => {
    process.on('message', receive)
    return async () => { process.off('message', receive); firstJoined.resolve(); await work }
  }, 'managed-controller-fixture.agent')
}
