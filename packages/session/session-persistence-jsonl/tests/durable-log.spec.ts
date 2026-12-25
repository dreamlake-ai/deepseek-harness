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

async function collectRecovery(view: NonNullable<ReturnType<JsonlSessionHandle['durableLog']>>) {
  if (!view.recoveryEntries) throw new Error('missing recovery reader')
  const rows: Uint8Array[] = []
  for await (const row of view.recoveryEntries()) rows.push(row)
  return rows
}

async function reopenedPrefix(compression: 'none' | 'zstd', torn = false) {
  const f = await setup(compression)
  f.session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
  f.session.append('session/end-seed', {})
  await f.view.acknowledge(); await f.handle.close()
  const bytes = await readFile(f.path)
  if (torn) await appendFile(f.path, compression === 'none' ? '{"type":' : Buffer.from([0x28, 0xb5, 0x2f]))
  const handle = await f.ctx.sessionPersistence.open(f.session.id, 'write')
  if (!(handle instanceof JsonlSessionHandle)) throw new Error('missing reopened writer')
  // This handle-level fixture keeps the already published Session; bind its exact object.
  handle.bindSource(f.session)
  const view = f.ctx.sessionPersistence.durableLog(f.session)
  if (!view) throw new Error('missing reopened view')
  return { ...f, handle, view, bytes }
}

describe('owning JSONL durable log', () => {
  it.each(['none', 'zstd'] as const)('settles a no-suffix %s prefix only at explicit flush', async (compression) => {
    const { ctx, session, handle, view, path, bytes } = await reopenedPrefix(compression)
    const flush = vi.spyOn(handle, 'flush')
    await expect(collectRecovery(view)).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    expect(flush).not.toHaveBeenCalled(); expect(await readFile(path)).toEqual(bytes)
    await expect(ctx.sessionPersistence.open(session.id, 'write')).rejects.toThrow()
    await handle.flush()
    expect(await collectRecovery(view)).toHaveLength(3)
    expect(await readFile(path)).toEqual(bytes)
    expect(session.seq).toBe(3)
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

  it.each(['none', 'zstd'] as const)('waits for %s torn-tail repair fsync before recovery is readable', async (compression) => {
    const { handle, view, path, bytes } = await reopenedPrefix(compression, true)
    const proto = await syncPrototype(path)
    // oxlint-disable-next-line typescript/unbound-method -- Call the saved FileHandle method with its actual receiver below.
    const sync = proto.sync
    const entered = barrier(), release = barrier()
    let held = false, settled = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: { sync(): Promise<void> }) {
      if (!held) { held = true; entered.release(); await release.promise }
      return sync.call(this)
    })
    const pending = handle.flush().finally(() => { settled = true })
    try {
      await entered.promise
      expect(settled).toBe(false)
      await expect(collectRecovery(view)).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    } finally { release.release(); await pending }
    expect(await collectRecovery(view)).toHaveLength(3)
    expect(await readFile(path)).toEqual(bytes)
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

  it.each(['none', 'zstd'] as const)('retains %s recovery refusal after repair fsync fails', async (compression) => {
    const { handle, view, path } = await reopenedPrefix(compression, true)
    const proto = await syncPrototype(path)
    const sync = vi.spyOn(proto, 'sync').mockRejectedValueOnce(new Error('repair fsync failed'))
    await expect(handle.flush()).rejects.toThrow('repair fsync failed')
    sync.mockRestore()
    await expect(collectRecovery(view)).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    await handle.flush()
    await expect(collectRecovery(view)).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

  it('explicitly flushes complete rows from a torn zstd frame without appending a new event', async () => {
    const { ctx, session, handle, view, path } = await setup('zstd')
    await view.acknowledge(); await handle.close()
    const recovered = session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const frame = await compressZstdFrame(Buffer.from(eventLine(recovered) + '\n'))
    await appendFile(path, frame.subarray(0, -2))
    const reopened = await ctx.sessionPersistence.open(session.id, 'write')
    if (!(reopened instanceof JsonlSessionHandle)) throw new Error('missing reopened writer')
    reopened.bindSource(session)
    const restored = ctx.sessionPersistence.durableLog(session)
    if (!restored) throw new Error('missing restored writer')
    await expect(collectRecovery(restored)).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    await reopened.flush()
    expect(await collectRecovery(restored)).toHaveLength(2)
    expect((await reopened.read()).events.map(row => row.seq)).toEqual([0, 1])
    expect(zstdDecompressSync(await readFile(path)).toString('utf8')).toContain(eventLine(recovered) + '\n')
    await expect(restored.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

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
