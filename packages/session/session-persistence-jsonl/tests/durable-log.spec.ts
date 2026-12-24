import { describe, expect, it, onTestFinished, vi, afterEach } from 'vitest'
import { HarnessError } from '@deepseek-ai/dsh-llm'
import { SessionDurableLogError } from '@deepseek-ai/dsh-session-persistence'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createLiveSession, createUnpublishedSession, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { SessionSeq, type SessionId } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import * as JsonlSessionPersistence from '../src/index.ts'
import { JsonlSessionHandle } from '../src/storage.ts'
import { eventLine, logPath } from '../src/format.ts'
import { compressZstdFrame } from '../src/zstd.ts'
import { mkdtemp, readFile, rm, open, appendFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { zstdDecompressSync } from 'node:zlib'

afterEach(() => vi.restoreAllMocks())

async function setup(compression: 'none' | 'zstd' = 'none') {
  const root = await mkdtemp(join(tmpdir(), 'dsh-durable-log-'))
  const ctx = new Context()
  onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
  await ctx.plugin(SessionStore)
  await ctx.plugin(MemorySessionDataService)
  await ctx.plugin(JsonlSessionPersistence, { root, compression })
  const session = await createLiveSession(ctx, { id: brandString<SessionId>('durable') })
  const handle = await ctx.sessionPersistence.create(session.header)
  session.append('turn/start', { turn: 1 })
  const view = ctx.sessionPersistence.durableLog(session)
  if (!view || !(handle instanceof JsonlSessionHandle)) throw new Error('missing owning writer')
  return { ctx, root, session, handle, view, path: logPath(root, session.header.cwd, session.id, compression) }
}

async function syncPrototype(path: string) {
  const probe = await open(path, 'r')
  const proto = Object.getPrototypeOf(probe) as { sync(): Promise<void> }
  await probe.close()
  return proto
}

function barrier() {
  let release!: () => void
  const promise = new Promise<void>((resolve) => { release = resolve })
  return { promise, release }
}

describe('owning JSONL durable log', () => {
  it('preserves the durable refusal code, identity and cause through HarnessError', () => {
    const cause = new Error('writer failed')
    const error = new SessionDurableLogError(brandString<SessionId>('refused'), 'SESSION_DURABLE_LOG_CLOSING', 'closing', { cause })
    expect(error).toBeInstanceOf(HarnessError)
    expect(error).toMatchObject({ name: 'SessionDurableLogError', code: 'SESSION_DURABLE_LOG_CLOSING', sessionId: 'refused', cause })
  })

  for (const compression of ['none', 'zstd'] as const) {
    it(`acknowledges exact prepared bytes in actual ${compression} storage`, async () => {
      const { session, handle, view, path } = await setup(compression)
      const candidate = SessionStore.prepareAppend(session, 'turn/end', { turn: 1, reason: { kind: 'completed' } })
      const encoded = view.encodedEntry(candidate.event)
      const committed = candidate.commit()
      const ack = await view.acknowledge()
      expect(ack.liveFromSeq).toBe(0)
      expect(ack.through).toBe(committed)
      const bytes = await readFile(path)
      const plain = compression === 'zstd' ? zstdDecompressSync(bytes) : bytes
      expect(plain.subarray(-encoded.byteLength)).toEqual(Buffer.from(encoded))
      expect((await handle.read()).events.map(event => event.seq)).toEqual([0, 1])
    })
  }

  it('does not acknowledge while the actual file fsync is held', async () => {
    const { session, view, path } = await setup()
    await view.acknowledge()
    const proto = await syncPrototype(path)
    const realSync = proto.sync
    const entered = barrier(), resume = barrier()
    let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: { sync(): Promise<void> }) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return realSync.call(this)
    })
    const event = session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    let settled = false
    const pending = view.acknowledge().finally(() => { settled = true })
    await entered.promise
    expect(settled).toBe(false)
    resume.release()
    expect((await pending).through).toBe(event)
  })

  it('propagates actual fsync rejection rather than returning a durable receipt', async () => {
    const { session, view, path } = await setup()
    await view.acknowledge()
    const proto = await syncPrototype(path), realSync = proto.sync
    let failed = false
    const spy = vi.spyOn(proto, 'sync').mockImplementation(async function (this: { sync(): Promise<void> }) {
      if (!failed) { failed = true; throw new Error('owned fsync refused') }
      return realSync.call(this)
    })
    session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    await expect(view.acknowledge()).rejects.toThrow('owned fsync refused')
    spy.mockRestore()
  })

  it('captures the event at call time while later contiguous appends need their own receipt', async () => {
    const { session, view, path } = await setup()
    await view.acknowledge()
    const proto = await syncPrototype(path), realSync = proto.sync
    const entered = barrier(), resume = barrier()
    let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: { sync(): Promise<void> }) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return realSync.call(this)
    })
    const first = session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const pending = view.acknowledge()
    await entered.promise
    const later = session.append('turn/start', { turn: 2 })
    resume.release()
    expect((await pending).through).toBe(first)
    expect((await view.acknowledge()).through).toBe(later)
  })

  it('refuses missing, foreign same-id, and closing writer views', async () => {
    const { ctx, session, handle, view } = await setup()
    const foreign = await createUnpublishedSession(ctx, { id: session.id })
    expect(ctx.sessionPersistence.durableLog(foreign)).toBeUndefined()
    const absent = await createLiveSession(ctx, { id: brandString<SessionId>('missing') })
    expect(ctx.sessionPersistence.durableLog(absent)).toBeUndefined()
    handle.bindSource(foreign)
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_SOURCE_CONFLICT' })
    expect(() => view.encodedEntry({ type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } })).toThrow()
    await handle.close()
    expect(ctx.sessionPersistence.durableLog(session)).toBeUndefined()
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_CLOSING' })
  })

  it('refuses closure during an awaited write, even after the bytes reached disk', async () => {
    const { session, handle, view, path } = await setup()
    await view.acknowledge()
    const proto = await syncPrototype(path), realSync = proto.sync
    const entered = barrier(), resume = barrier()
    let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: { sync(): Promise<void> }) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return realSync.call(this)
    })
    session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const pending = expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_CLOSING' })
    await entered.promise
    const closing = handle.close()
    resume.release()
    await pending
    await closing
  })

  it('rechecks exact writer ownership after the final queued acknowledgement settles', async () => {
    const { ctx, session, handle, view } = await setup()
    await view.acknowledge()
    const foreign = await createUnpublishedSession(ctx, { id: session.id })
    const proto = Object.getPrototypeOf(handle) as {
      enqueueChain(operation: () => Promise<void>): Promise<void>
    }
    const enqueue = proto.enqueueChain
    let changed = false
    vi.spyOn(proto, 'enqueueChain').mockImplementation(async function (this: JsonlSessionHandle, operation) {
      await enqueue.call(this, operation)
      if (!changed) { changed = true; handle.bindSource(foreign) }
    })
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_SOURCE_CONFLICT' })
  })

  it('does not certify an explicit append substituted for a routed event', async () => {
    const { session, handle, view } = await setup()
    await view.acknowledge()
    const explicit = handle.append([{ type: 'turn/end', seq: SessionSeq(1), time: 5, data: { turn: 1, reason: { kind: 'completed' } } }])
    const refused = expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    await explicit
    await refused
    expect(session.seq).toBe(1)
  })

  it('repairs a real torn tail before a resumed live range can be acknowledged', async () => {
    const { ctx, session, handle, path } = await setup()
    await ctx.sessions.flush(session)
    await handle.close()
    await appendFile(path, '{"type":"turn/end","seq":1')
    const resumed = await ctx.sessionPersistence.open(session.id, 'write')
    expect(resumed).toBeInstanceOf(JsonlSessionHandle)
    session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const view = ctx.sessionPersistence.durableLog(session)
    if (!view) throw new Error('missing resumed writer')
    const ack = await view.acknowledge()
    expect(ack.liveFromSeq).toBe(1)
    expect(ack.through.seq).toBe(1)
    const reader = await ctx.sessionPersistence.open(session.id, 'read')
    expect((await reader.read()).events.map(event => event.seq)).toEqual([0, 1])
    await reader.close()
    await resumed.close()
  })
  it('durably rewrites complete rows recovered from an actual torn zstd frame', async () => {
    const { ctx, session, handle, view, path } = await setup('zstd')
    await view.acknowledge()
    await handle.close()
    const recovered = session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const frame = await compressZstdFrame(Buffer.from(eventLine(recovered) + '\n'))
    await appendFile(path, frame.subarray(0, -2))
    const resumed = await ctx.sessionPersistence.open(session.id, 'write')
    const event = session.append('turn/start', { turn: 2 })
    const resumedView = ctx.sessionPersistence.durableLog(session)
    if (!resumedView) throw new Error('missing resumed writer')
    expect((await resumedView.acknowledge()).through).toBe(event)
    const bytes = zstdDecompressSync(await readFile(path)).toString('utf8')
    expect(bytes).toContain(eventLine(recovered) + '\n')
    expect((await resumed.read()).events.map(row => row.seq)).toEqual([0, 1, 2])
    await resumed.close()
  })

})
