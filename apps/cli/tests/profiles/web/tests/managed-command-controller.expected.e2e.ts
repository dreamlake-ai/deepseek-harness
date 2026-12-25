/** Built Web profile: same-cookie HTTP/WS authority, real generated child, retained command cuts. */
import { randomUUID } from 'node:crypto'
import { writeFile, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import WebSocket from 'ws'
import { expect, it } from 'vitest'
import type { SessionCommandFrame } from '@deepseek-ai/dsh-api-session-controller/types'
import { withDefaultWeb, webGet, webRequest } from './default-web-process.ts'

it('uses the default Web preset for cold marker recovery, two residencies of one real child and four commands', async (test) => {
  let patch = ''
  await withDefaultWeb(test, async (app) => {
    await app.request('roster')
    await expect.poll(async () => {
      try { return JSON.parse(await readFile(join(app.root, 'home', 'managed-fixture-ready.json'), 'utf8')) as unknown }
      catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined; throw error }
    }, { timeout: 10000 }).toEqual({ ready: true, agentLive: false, sessionLive: false, markers: 2, lastType: 'session/end-seed' })
    const auth = await webGet(app.url, test.signal), cookie = auth.headers['set-cookie']?.[0]?.split(';', 1)[0]
    if (!cookie) throw new Error('Owned Web authentication cookie missing')
    const rpc = async (method: string, request: object, credential = cookie) => {
      const rpcId = randomUUID(), response = await webRequest(new URL(`/api/session/${method}`, app.url), test.signal, {
        method: 'POST', headers: { cookie: credential, 'content-type': 'application/json' },
        body: JSON.stringify({ type: 'client-request', rpcId, method: `session/${method}`, payload: { args: { request } } }),
      })
      return { status: response.status, body: JSON.parse(response.text) as { type: string; result?: unknown; error?: unknown } }
    }
    const wsUrl = new URL('/api/remote.mux', app.url); wsUrl.protocol = 'ws:'
    const socket = new WebSocket(wsUrl, { headers: { cookie } })
    const queue: { type: string; value?: SessionCommandFrame; error?: unknown }[] = []
    let wake = () => {}, closed = false
    socket.on('message', (bytes) => {
      if (queue.length >= 64) { socket.close(); return }
      let buffer: Buffer
      if (Array.isArray(bytes)) buffer = Buffer.concat(bytes)
      else if (Buffer.isBuffer(bytes)) buffer = bytes
      else buffer = Buffer.from(bytes)
      queue.push(JSON.parse(buffer.toString('utf8')) as typeof queue[number]); wake()
    })
    socket.on('close', () => { closed = true; wake() })
    const next = async () => {
      while (!queue.length) {
        if (closed) throw new Error('Owned Remote stream closed before its expected frame')
        test.signal.throwIfAborted()
        await new Promise<void>((resolve) => { wake = resolve })
      }
      return queue.shift()!
    }
    const close = async () => { if (closed) return; await new Promise<void>((resolve) => { socket.once('close', resolve); socket.close() }) }
    const abort = () => { socket.terminate() }; test.signal.addEventListener('abort', abort, { once: true })
    try {
      await new Promise<void>((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject) })
      for (const suffix of ['first', 'second', 'third', 'fourth']) {
        const address = { sessionId: 'generated-managed-web-root', ref: { version: 1, commandId: suffix, requestId: suffix, attemptId: 'attempt', launchId: 'launch' } }
        socket.send(JSON.stringify({ type: 'open', streamId: suffix, endpoint: 'session/commandObserve', payload: { args: { request: address } } }))
        expect(await next()).toMatchObject({ type: 'item', value: { kind: 'ready', ...address } })
        const opened = await rpc('commandOpen', { ...address, deadlineAt: Date.now() + 30000, content: [{ type: 'text', text: 'generated fixture' }] })
        expect(opened, JSON.stringify({ command: suffix, ...opened })).toMatchObject({ status: 200, body: { type: 'server-response', result: { ok: true, value: { opened: true } } } })
        let result: Extract<SessionCommandFrame, { kind: 'result' }> | undefined
        const effects: string[] = []
        for (let n = 0; n < 64; n++) {
          const frame = await next(); expect(frame.type).toBe('item')
          if (frame.value?.kind === 'result') { result = frame.value; break }
          if (frame.value?.kind !== 'permit') throw new Error('Expected one exact permit frame')
          effects.push(frame.value.request.effect)
          expect(await rpc('commandPermit', { sessionId: address.sessionId, answer: { ...frame.value.request, allow: true } })).toMatchObject({ status: 200, body: { result: { ok: true, value: { accepted: true } } } })
        }
        expect(result).toMatchObject({ kind: 'result', result: { state: 'cut', durable: true } })
        if (result?.result.state !== 'cut') throw new Error('Missing actual durable cut')
        expect(new Set(result.result.cut.turns.map(turn => turn.sessionId)).size).toBe(suffix === 'first' ? 2 : 1)
        if (suffix === 'first') {
          expect(effects.filter(effect => effect === 'activation')).toHaveLength(2)
          const turns = result.result.cut.turns.filter(turn => turn.sessionId !== address.sessionId)
          expect(turns).toHaveLength(2)
          expect(turns[0]!.sessionId).toBe(turns[1]!.sessionId)
          expect(turns[1]!.startSeq).toBeGreaterThan(turns[0]!.endSeq)
          expect(turns[0]!.messageId).not.toBe(turns[1]!.messageId)
        }
        expect(await next()).toEqual({ type: 'end', streamId: suffix })
        expect(await rpc('commandStatus', address)).toMatchObject({ body: { result: { ok: true, value: { state: 'result', result: { state: 'cut' } } } } })
      }
      expect(await rpc('commandOpen', { sessionId: 'generated-managed-web-root', ref: {} })).not.toMatchObject({ body: { result: { ok: true, value: { opened: true } } } })
    } finally { test.signal.removeEventListener('abort', abort); await close() }
  }, { get patches() { return [patch] }, prepare: async (root) => {
    patch = join(root, 'managed.patch.yml')
    await writeFile(patch, JSON.stringify([{ id: 'agent-default-model', config: { provider: 'generated-managed', model: 'fixture' } }, { insert: [{ id: 'managed-generated-fixture', name: fileURLToPath(new URL('./fixtures/managed-command-controller.mjs', import.meta.url)) }] }]))
  } })
}, 60000)
