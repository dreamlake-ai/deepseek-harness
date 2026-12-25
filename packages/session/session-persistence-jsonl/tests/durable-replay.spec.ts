import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { createLiveSession, createUnpublishedSession, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { buildSessionHeader, SessionSeq, SessionLogOffset, type SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import * as Jsonl from '../src/index.ts'
import { readDurableEntries } from '../src/durable-replay.ts'
import { compressZstdFrame } from '../src/zstd.ts'
import { JsonlSessionHandle } from '../src/storage.ts'
import { logPath, generationLogPath } from '../src/format.ts'
import { mkdtemp, writeFile, readFile, open, rm, appendFile, rename, stat, mkdir } from 'node:fs/promises'
import { join, dirname } from 'node:path'
import { tmpdir } from 'node:os'
import { constants, zstdCompressSync } from 'node:zlib'

const id = brandString<SessionId>('bounded')
const header = { type: 'session', version: 4, id, createdAt: 1, isSeeded: false, delegationDepth: 0 }
const event = (seq = 0) => ({ type: 'turn/start', seq, time: 1, data: { turn: seq + 1 } })
const line = (value: unknown) => Buffer.from(JSON.stringify(value) + '\n')
afterEach(() => vi.restoreAllMocks())

async function fixture(bytes: Buffer, compressed = false) {
  const dir = await mkdtemp(join(tmpdir(), 'dsh-durable-replay-'))
  onTestFinished(() => rm(dir, { recursive: true, force: true }))
  const path = join(dir, compressed ? 'log.jsonl.zstd' : 'log.jsonl')
  await writeFile(path, compressed ? await compressZstdFrame(bytes) : bytes)
  return path
}
async function collect(source: AsyncIterable<Uint8Array>) {
  const rows: Buffer[] = []
  for await (const row of source) rows.push(Buffer.from(row))
  return rows
}
async function prototype(path: string) {
  const handle = await open(path, 'r')
  const proto = Object.getPrototypeOf(handle) as typeof handle
  await handle.close()
  return proto
}
function barrier() {
  let release!: () => void
  const promise = new Promise<void>((resolve) => { release = resolve })
  return { promise, release }
}

/** Actual file open plus normal structural/surface restore, with no running Agent. */
async function restoredIdle(compression: 'none' | 'zstd' = 'none', torn = false) {
  const root = await mkdtemp(join(tmpdir(), 'dsh-restored-recovery-'))
  const ctx = new Context()
  onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
  await ctx.plugin(SessionStore)
  await ctx.plugin(MemorySessionDataService)
  await ctx.plugin(Jsonl, { root, compression })
  const seed: SessionEvent[] = [
    { type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } },
  ]
  if (torn) seed.push({ type: 'session/end-seed', seq: SessionSeq(2), time: 3, data: {} })
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id))
  await initial.append(seed)
  await initial.close()
  const path = logPath(root, initial.header.cwd, id, compression)
  if (torn) await appendFile(path, compression === 'none' ? '{"type":' : Buffer.from([0x28, 0xb5, 0x2f]))
  const handle = await ctx.sessionPersistence.open(id, 'write')
  if (!(handle instanceof JsonlSessionHandle)) throw new Error('missing owning JSONL writer')
  const stored = await handle.read()
  // The memory data provider performs checkSessionLog; prepare performs normal
  // surface replay. Persist the detached resume suffix before announcement,
  // matching the production persisted-data lifecycle without launching an Agent.
  const data = await ctx.sessionData.create(handle.header, { seed: stored.events, inheritedEventCount: handle.inheritedEventCount })
  const session = ctx.sessions.prepare(data, { mode: 'restore' })
  const suffix = await data.readEvents(SessionLogOffset(stored.events.length))
  if (suffix.length > 0) await handle.append(suffix)
  ctx.sessions.enter(session)
  ctx.sessions.announce(session)
  const view = ctx.sessionPersistence.durableLog(session)!
  return { root, ctx, path, handle, session, view }
}

describe('read-only restored-prefix recovery', () => {
  it.each(['none', 'zstd'] as const)('reads actual restored-idle %s history without a live ACK or new write', async (compression) => {
    const { path, handle, session, view } = await restoredIdle(compression)
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    await expect(collect(view.entries!())).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    const before = await stat(path), bytes = await readFile(path), seq = session.seq
    const append = vi.spyOn(handle, 'append'), flush = vi.spyOn(handle, 'flush'), drain = vi.spyOn(handle, 'drainLive')
    const rows = await collect(view.recoveryEntries!())
    expect(rows.map(row => JSON.parse(row.toString()).type)).toEqual(['turn/start', 'turn/end', 'session/end-seed'])
    expect(session.seq).toBe(seq)
    expect(await readFile(path)).toEqual(bytes)
    expect(await stat(path)).toMatchObject({ size: before.size, mtimeMs: before.mtimeMs, ctimeMs: before.ctimeMs })
    expect(append).not.toHaveBeenCalled(); expect(flush).not.toHaveBeenCalled(); expect(drain).not.toHaveBeenCalled()
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

  it('refuses pending mutation and a completed inter-yield barrier even when bytes and sequence stay equal', async () => {
    const { path, handle, view } = await restoredIdle()
    const rows = view.recoveryEntries!()[Symbol.asyncIterator]()
    expect((await rows.next()).done).toBe(false)
    const before = await readFile(path)
    const pending = handle.flush()
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    await pending
    expect(await readFile(path)).toEqual(before)
    await expect(rows.next()).rejects.toThrow('restored prefix is not stable')
    expect(await collect(view.recoveryEntries!())).toHaveLength(3)
  })

  it('keeps rejected mutation refusal after a later successful barrier', async () => {
    const { path, handle, view } = await restoredIdle()
    const before = await readFile(path)
    const control = new AbortController(); control.abort(new Error('fixture aborted mutation'))
    await expect(handle.flush({ signal: control.signal })).rejects.toThrow('fixture aborted mutation')
    await handle.flush()
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    expect(await readFile(path)).toEqual(before)
  })

  it.each([
    ['closing', 1], ['foreign-source', 1], ['closing', 3], ['foreign-source', 3],
  ] as const)('refuses %s after %s rows before restored-prefix completion', async (change, count) => {
    const { ctx, handle, view } = await restoredIdle()
    const rows = view.recoveryEntries!()[Symbol.asyncIterator]()
    for (let i = 0; i < count; i++) expect((await rows.next()).done).toBe(false)
    if (change === 'closing') await handle.close()
    else handle.bindSource(await createUnpublishedSession(ctx, { id }))
    await expect(rows.next()).rejects.toMatchObject({ code: change === 'closing' ? 'SESSION_DURABLE_LOG_CLOSING' : 'SESSION_DURABLE_LOG_SOURCE_CONFLICT' })
  })

  it('refuses live buffered work and preserves distinct later ACK semantics', async () => {
    const { session, view } = await restoredIdle()
    const rows = view.recoveryEntries!()[Symbol.asyncIterator]()
    expect((await rows.next()).done).toBe(false)
    const next = session.append('turn/start', { turn: 2 })
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    await expect(rows.next()).rejects.toThrow('restored prefix is not stable')
    expect((await view.acknowledge()).through).toBe(next)
    expect(await collect(view.entries!())).toHaveLength(4)
  })

  it('refuses a held real fsync drain and permits a fresh read only after its successful ACK', async () => {
    const { path, session, view } = await restoredIdle()
    const proto = await prototype(path), original = proto.sync
    const entered = barrier(), resume = barrier()
    let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: typeof proto) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return original.call(this)
    })
    session.append('turn/start', { turn: 2 })
    const pending = view.acknowledge()
    try {
      await entered.promise
      await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    } finally { resume.release(); await pending }
    expect(await collect(view.recoveryEntries!())).toHaveLength(4)
  })

  it('retains recovery refusal after rejected actual fsync even when a later live ACK succeeds', async () => {
    const { path, session, view } = await restoredIdle()
    const proto = await prototype(path)
    const failure = vi.spyOn(proto, 'sync').mockRejectedValueOnce(new Error('fixture fsync failure'))
    session.append('turn/start', { turn: 2 })
    await expect(view.acknowledge()).rejects.toThrow('fixture fsync failure')
    failure.mockRestore()
    await view.acknowledge()
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    expect(await collect(view.entries!())).toHaveLength(4)
  })

  it.each(['none', 'zstd'] as const)('refuses an unrepaired %s physical tail without changing bytes', async (compression) => {
    const { path, view } = await restoredIdle(compression, true)
    const before = await readFile(path)
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    expect(await readFile(path)).toEqual(before)
  })

  it('refuses unmaterialized empty history without creating an artifact', async () => {
    const root = await mkdtemp(join(tmpdir(), 'dsh-recovery-unmaterialized-'))
    const ctx = new Context()
    onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
    await ctx.plugin(SessionStore); await ctx.plugin(MemorySessionDataService); await ctx.plugin(Jsonl, { root, compression: 'none' })
    const data = await ctx.sessionData.create(buildSessionHeader(id))
    await ctx.sessionPersistence.create(data.header)
    const session = ctx.sessions.prepare(data, { mode: 'create' })
    ctx.sessions.enter(session); ctx.sessions.announce(session)
    const view = ctx.sessionPersistence.durableLog(session)!
    await expect(collect(view.recoveryEntries!())).rejects.toThrow('restored prefix is not stable')
    await expect(stat(logPath(root, session.header.cwd, id, 'none'))).rejects.toMatchObject({ code: 'ENOENT' })
  })
})

describe('bounded durable replay', () => {
  for (const compressed of [false, true]) {
    it(`returns exact original rows from an actual ${compressed ? 'zstd' : 'none'} file`, async () => {
      const first = Buffer.from('{"type":"turn/start", "seq":0,"time":1,"data":{"turn":1}}\n')
      const path = await fixture(Buffer.concat([line(header), first, line(event(1))]), compressed)
      expect(await collect(readDurableEntries(path, id, 0))).toEqual([first])
    })
    it(`refuses truncated ${compressed ? 'zstd' : 'none'} storage`, async () => {
      const path = await fixture(Buffer.concat([line(header), line(event())]), compressed)
      const bytes = await readFile(path)
      await writeFile(path, bytes.subarray(0, -1))
      await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow()
    })
    it(`joins resources on consumer return for ${compressed ? 'zstd' : 'none'}`, async () => {
      const path = await fixture(Buffer.concat([line(header), line(event()), line(event(1))]), compressed)
      const proto = await prototype(path)
      const originalRead = proto.read
      let owned: typeof proto | undefined
      vi.spyOn(proto, 'read').mockImplementation(function (this: typeof proto, ...args: Parameters<typeof originalRead>) {
        // oxlint-disable-next-line typescript/no-this-alias -- retain the actual spied file handle to verify joined closure
        owned = this
        return originalRead.apply(this, args)
      })
      const rows = readDurableEntries(path, id, 1)
      expect((await rows.next()).done).toBe(false)
      await rows.return(undefined)
      expect(owned?.fd).toBe(-1)
    })
  }

  it('charges all ordinary and inherited plaintext before JSON parsing, including compressed bombs', async () => {
    const huge = Buffer.from('x'.repeat(4 * 1024 * 1024 + 1))
    for (const compressed of [false, true]) {
      const path = await fixture(Buffer.concat([line(header), huge]), false)
      if (compressed) {
        const compressedPath = path + '.zstd'
        await writeFile(compressedPath, zstdCompressSync(Buffer.concat([line({ ...header, isSeeded: true }), huge]), {
          params: { [constants.ZSTD_c_contentSizeFlag]: 0, [constants.ZSTD_c_checksumFlag]: 1 },
        }))
        await expect(collect(readDurableEntries(compressedPath, id, 0))).rejects.toThrow('all-row plaintext byte limit')
      } else await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow('all-row plaintext byte limit')
    }
  })

  it('refuses an oversized declared compressed frame before output allocation', async () => {
    const path = await fixture(Buffer.alloc(0), true)
    const oversizedFrame = Buffer.alloc(12)
    oversizedFrame.writeUInt32LE(0xFD2FB528, 0)
    oversizedFrame[4] = 0xa0
    oversizedFrame.writeUInt32LE(4 * 1024 * 1024 + 1, 5)
    oversizedFrame[9] = 1
    await writeFile(path, oversizedFrame)
    await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow('declared frame content')
  })

  it('refuses an excessive decompressor window and too many empty frames', async () => {
    const path = await fixture(Buffer.alloc(0), true)
    await writeFile(path, Buffer.from([0x28, 0xb5, 0x2f, 0xfd, 0, 0xf8, 1, 0, 0]))
    await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow()
    const empty = await compressZstdFrame(Buffer.alloc(0))
    await writeFile(path, Buffer.concat(Array.from({ length: 65537 }, () => empty)))
    await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow('compressed frame limit')
  })

  it('charges a large ordinary row rather than only managed rows', async () => {
    const path = await fixture(Buffer.concat([line(header), line({ ...event(), type: 'optional/large', ignorable: true, data: 'a'.repeat(4 * 1024 * 1024) })]), true)
    await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow('all-row plaintext byte limit')
  })

  it('enforces header, row and physical limits', async () => {
    const largeHeader = await fixture(Buffer.from(' '.repeat(65537)))
    await expect(collect(readDurableEntries(largeHeader, id, 0))).rejects.toThrow('header byte limit')
    const rows = await fixture(Buffer.concat([line(header), ...Array.from({ length: 8192 }, (_, seq) => line(event(seq)))]))
    await expect(collect(readDurableEntries(rows, id, 8191))).rejects.toThrow('row limit')
    const oversized = await fixture(Buffer.alloc(0))
    const handle = await open(oversized, 'r+')
    await handle.truncate(64 * 1024 * 1024 + 1)
    await handle.close()
    await expect(collect(readDurableEntries(oversized, id, 0))).rejects.toThrow('physical byte limit')
  })

  it('refuses malformed UTF-8, unknown required events, historical headers and missing cuts', async () => {
    const cases = [
      Buffer.concat([line(header), Buffer.from([0xff, 10])]),
      Buffer.concat([line(header), line({ ...event(), type: 'unknown-required/event' })]),
      Buffer.concat([line({ ...header, version: 3 }), line(event())]),
      Buffer.concat([line(header), line(event(1))]),
    ]
    for (const bytes of cases) {
      const path = await fixture(bytes)
      await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow()
    }
    const path = await fixture(Buffer.concat([line(header), line(event())]))
    await expect(collect(readDurableEntries(path, id, 1))).rejects.toThrow('incomplete acknowledged cut')
  })

  it('checks checksums even when all requested row bytes were emitted', async () => {
    const path = await fixture(Buffer.concat([line(header), line(event())]), true)
    const bytes = await readFile(path)
    bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1
    await writeFile(path, bytes)
    await expect(collect(readDurableEntries(path, id, 0))).rejects.toThrow()
  })

  it('accepts UTF-8 and LF boundaries split into one-byte actual reads', async () => {
    const row = line({ ...event(), type: 'unknown/optional', ignorable: true, data: '中' })
    const path = await fixture(Buffer.concat([line(header), row]))
    const proto = await prototype(path), original = proto.read
    vi.spyOn(proto, 'read').mockImplementation(function (this: typeof proto, ...args: Parameters<typeof original>) {
      return original.call(this, { ...args[0], length: 1 })
    })
    expect(await collect(readDurableEntries(path, id, 0))).toEqual([row])
  })

  it('refuses append, replacement and same-length rewrite during a scan', async () => {
    for (const change of ['append', 'replace', 'rewrite'] as const) {
      const bytes = Buffer.concat([line(header), line(event()), line(event(1))])
      const path = await fixture(bytes)
      const rows = readDurableEntries(path, id, 1)
      await rows.next()
      if (change === 'append') await appendFile(path, line(event(2)))
      if (change === 'replace') { await writeFile(path + '.next', bytes); await rename(path + '.next', path) }
      if (change === 'rewrite') {
        const replacement = Buffer.from(bytes.toString().replace('"turn":2', '"turn":3'))
        await writeFile(path, replacement)
      }
      await expect(collect(rows)).rejects.toThrow('source changed')
    }
  })

  it('joins a held file read after abort and closes the descriptor', async () => {
    const path = await fixture(Buffer.concat([line(header), line(event())]), true)
    const proto = await prototype(path), original = proto.read
    const entered = barrier(), resume = barrier()
    let owned: typeof proto | undefined
    vi.spyOn(proto, 'read').mockImplementation(async function (this: typeof proto, ...args: Parameters<typeof original>) {
      // oxlint-disable-next-line typescript/no-this-alias -- retain the actual spied file handle to verify joined closure
      owned = this
      entered.release(); await resume.promise
      return original.apply(this, args)
    })
    const control = new AbortController()
    let settled = false
    const pending = collect(readDurableEntries(path, id, 0, control.signal)).finally(() => { settled = true })
    const result = expect(pending).rejects.toThrow()
    await entered.promise
    control.abort()
    await new Promise(resolve => setTimeout(resolve, 10))
    expect(settled).toBe(false)
    resume.release()
    await result
    expect(owned?.fd).toBe(-1)
  })

  it.each(['closing', 'foreign-source'] as const)('refuses %s after a yielded row before returning more evidence', async (change) => {
    const root = await mkdtemp(join(tmpdir(), 'dsh-owned-replay-loss-'))
    const ctx = new Context()
    onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
    await ctx.plugin(SessionStore)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(Jsonl, { root, compression: 'none' })
    const session = await createLiveSession(ctx, { id })
    const handle = await ctx.sessionPersistence.create(session.header)
    if (!(handle instanceof JsonlSessionHandle)) throw new Error('missing owning handle')
    session.append('turn/start', { turn: 1 })
    session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    const view = ctx.sessionPersistence.durableLog(session)!
    await view.acknowledge()
    const rows = view.entries!()[Symbol.asyncIterator]()
    expect((await rows.next()).done).toBe(false)
    if (change === 'closing') await handle.close()
    else handle.bindSource(await createUnpublishedSession(ctx, { id }))
    await expect(rows.next()).rejects.toMatchObject({ code: change === 'closing' ? 'SESSION_DURABLE_LOG_CLOSING' : 'SESSION_DURABLE_LOG_SOURCE_CONFLICT' })
  })

  it.each(['higher-generation', 'opposite-compression', 'duplicate-project'] as const)('refuses final completion after %s becomes selectable', async (change) => {
    const root = await mkdtemp(join(tmpdir(), 'dsh-replay-selection-'))
    const ctx = new Context()
    onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
    await ctx.plugin(SessionStore)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(Jsonl, { root, compression: 'none' })
    const session = await createLiveSession(ctx, { id })
    await ctx.sessionPersistence.create(session.header)
    session.append('turn/start', { turn: 1 })
    const view = ctx.sessionPersistence.durableLog(session)!
    await view.acknowledge()
    const original = logPath(root, session.header.cwd, id, 'none')
    const before = await stat(original)
    const bytes = await readFile(original)
    const rows = view.entries!()[Symbol.asyncIterator]()
    expect((await rows.next()).done).toBe(false)
    let competing = logPath(root, '/other-project', id, 'none')
    if (change === 'higher-generation') competing = generationLogPath(root, session.header.cwd, id, 5, 'none')
    else if (change === 'opposite-compression') competing = logPath(root, session.header.cwd, id, 'zstd')
    await mkdir(dirname(competing), { recursive: true })
    await writeFile(competing, change === 'opposite-compression' ? await compressZstdFrame(bytes) : bytes)
    expect(await stat(original)).toMatchObject({ ino: before.ino, size: before.size, mtimeMs: before.mtimeMs, ctimeMs: before.ctimeMs })
    let refusal = 'compression'
    if (change === 'higher-generation') refusal = 'log format v5'
    else if (change === 'duplicate-project') refusal = 'duplicate JSONL session id'
    await expect(rows.next()).rejects.toThrow(refusal)
  })

  it.each(['none', 'zstd'] as const)('requires prior owning ACK and never flushes on %s scan', async (compression) => {
    const root = await mkdtemp(join(tmpdir(), 'dsh-owned-replay-'))
    const ctx = new Context()
    onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
    await ctx.plugin(SessionStore)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(Jsonl, { root, compression })
    const session = await createLiveSession(ctx, { id })
    await ctx.sessionPersistence.create(session.header)
    session.append('turn/start', { turn: 1 })
    const view = ctx.sessionPersistence.durableLog(session)!
    await expect(collect(view.entries!())).rejects.toThrow('unbroken live range')
    await view.acknowledge()
    expect(await collect(view.entries!())).toHaveLength(1)
    const path = logPath(root, session.header.cwd, id, compression)
    const before = await stat(path)
    session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    expect(await collect(view.entries!())).toHaveLength(1)
    expect((await stat(path)).size).toBe(before.size)
    await view.acknowledge()
    expect(await collect(view.entries!())).toHaveLength(2)
  })
})


it.each(['none', 'zstd'] as const)('refuses an old durable view after close transfers %s ownership to deletion', async (compression) => {
  const { ctx, handle, view, path } = await restoredIdle(compression)
  const stream = view.recoveryEntries!()[Symbol.asyncIterator]()
  expect((await stream.next()).done).toBe(false)
  await handle.close()
  const reservation = await ctx.sessionPersistence.reserveDeletion(id)
  try {
    await expect(stream.next()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_CLOSING' })
    await expect(view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_CLOSING' })
    expect(await readFile(path)).not.toHaveLength(0)
  } finally { await stream.return?.(); await reservation.release() }
})
