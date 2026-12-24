import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { brandString } from '@deepseek-ai/dsh-brand'
import { buildSessionHeader, KNOWN_SESSION_EVENT_TYPES, SessionSeq, SessionLogOffset, type SessionEvent, type SessionId } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { JsonlSessionHandle } from '@deepseek-ai/dsh-session-persistence-jsonl/src/storage.ts'
import { logPath } from '@deepseek-ai/dsh-session-persistence-jsonl/src/format.ts'
import { createUnpublishedSession, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { restoreReleasedV4Artifact } from '@deepseek-ai/dsh-session-format-v3-to-v4'
import { sessionFormatCatalogOptions } from '@deepseek-ai/dsh-session-format-catalog/src/generated.ts'
import { mkdtemp, readFile, rm, open, appendFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { zstdDecompressSync } from 'node:zlib'
import { createSessionCommandJournal, ManagedCommandRoot, parseManagedCommandRecord, parseOpenCommandRequest } from '../src/index.ts'
import type { CommandJournal, ManagedCommandRecord } from '../src/index.ts'

afterEach(() => vi.restoreAllMocks())
const id = brandString<SessionId>('managed-root')
const ref = { version: 1, commandId: 'command', requestId: 'request', attemptId: 'attempt', launchId: 'launch' }
const opened = () => parseManagedCommandRecord({ ref, op: 'opened', deadlineAt: 10000, messageId: 'prompt' })
function append(journal: CommandJournal, record: ManagedCommandRecord) {
  journal.encodedBytes(record)
  return journal.append(record)
}
function barrier() {
  let release!: () => void
  const promise = new Promise<void>((resolve) => { release = resolve })
  return { promise, release }
}
async function prototype(path: string) {
  const fd = await open(path, 'r')
  const proto = Object.getPrototypeOf(fd) as typeof fd
  await fd.close()
  return proto
}

async function foreignSession() {
  const ctx = new Context()
  onTestFinished(() => ctx.fiber.dispose())
  await ctx.plugin(SessionStore)
  await ctx.plugin(MemorySessionDataService)
  return createUnpublishedSession(ctx, { id })
}

/** Actual persisted-data open/check and SessionStore restoration, without an Agent. */
async function fixture(compression: 'none' | 'zstd' = 'none', extra: SessionEvent[] = []) {
  const root = await mkdtemp(join(tmpdir(), 'dsh-managed-journal-'))
  const ctx = new Context()
  onTestFinished(async () => { await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }) })
  await ctx.plugin(SessionStore)
  await ctx.plugin(PersistedSessionDataService)
  await ctx.plugin(Jsonl, { root, compression })
  const initial = await ctx.sessionPersistence.create(buildSessionHeader(id))
  await initial.append([
    { type: 'turn/start', seq: SessionSeq(0), time: 1, data: { turn: 1 } },
    { type: 'turn/end', seq: SessionSeq(1), time: 2, data: { turn: 1, reason: { kind: 'completed' } } },
    ...extra,
  ])
  await initial.close()
  async function restore() {
    const spy = vi.spyOn(ctx.sessionPersistence, 'open')
    const data = await ctx.sessionData.open(id, { mode: 'write' })
    const handle = await spy.mock.results[0]!.value
    spy.mockRestore()
    if (!(handle instanceof JsonlSessionHandle)) throw new Error('not owning JSONL handle')
    const session = ctx.sessions.prepare(data, { mode: 'restore' })
    await data.flush()
    const detach = ctx.sessions.enter(session)
    ctx.sessions.announce(session)
    return { data, session, detach, handle, view: ctx.sessionPersistence.durableLog(session)! }
  }
  return { ctx, root, path: logPath(root, initial.header.cwd, id, compression), restore, ...await restore() }
}
async function ready(compression: 'none' | 'zstd' = 'none') {
  const f = await fixture(compression)
  const recovered = await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)
  if (recovered.status !== 'ready') throw new Error('unexpected unresolved fixture')
  return { ...f, ...recovered }
}
function command(f: Awaited<ReturnType<typeof ready>>) {
  const root = new ManagedCommandRoot(f.session.id, {
    journal: f.journal,
    clock: { wallNow: () => 1000, monotonicNow: () => 0, schedule: () => () => {} },
    authority: { publish: () => {} },
  }, f.prior)
  const result = root.open(parseOpenCommandRequest({ ref, deadlineAt: 10000, messageId: 'prompt' }), new AbortController())
  if (!result.opened) throw new Error(result.code)
  return result.command
}

describe('required root owning journal', () => {
  it('ACKs a captured admission prefix despite a later ordinary append, while final flush stays strict', async () => {
    const originalFixture = await fixture()
    vi.spyOn(originalFixture.ctx.sessionPersistence, 'durableLog').mockReturnValue(originalFixture.view)
    const readyJournal = await createSessionCommandJournal(originalFixture.session, originalFixture.ctx.sessionPersistence)
    if (readyJournal.status !== 'ready') throw new Error('no journal')
    const f = { ...originalFixture, ...readyJournal }
    append(f.journal, opened())
    const original = f.view.acknowledge.bind(f.view)
    const entered = barrier(), release = barrier()
    const spy = vi.spyOn(f.view, 'acknowledge').mockImplementation(async () => {
      const ack = await original(); entered.release(); await release.promise; return ack
    })
    const prefix = f.acknowledgePrefix()
    await entered.promise
    f.session.append('turn/start', { turn: 2 })
    release.release()
    await expect(prefix).resolves.toBeUndefined()
    spy.mockRestore()
    const second = barrier(), finish = barrier()
    vi.spyOn(f.view, 'acknowledge').mockImplementation(async () => {
      const ack = await original(); second.release(); await finish.promise; return ack
    })
    const stable = f.journal.flush()
    await second.promise
    f.session.append('turn/end', { turn: 2, reason: { kind: 'completed' } })
    finish.release()
    expect(await stable).toBe(false)
  })

  it('rechecks the owner after a held admission ACK', async () => {
    const f = await fixture(), entered = barrier(), release = barrier()
    let current = true
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue(f.view)
    const recovered = await createSessionCommandJournal(f.session, f.ctx.sessionPersistence, {
      owner: { assertCurrent() { if (!current) throw new Error('fixture owner revoked') } },
    })
    if (recovered.status !== 'ready') throw new Error('no journal')
    append(recovered.journal, opened())
    const original = f.view.acknowledge.bind(f.view)
    vi.spyOn(f.view, 'acknowledge').mockImplementation(async () => {
      const ack = await original(); entered.release(); await release.promise; return ack
    })
    const pending = recovered.acknowledgePrefix()
    const refused = expect(pending).rejects.toThrow('fixture owner revoked')
    await entered.promise; current = false; release.release(); await refused
  })

  it.each(['none', 'zstd'] as const)('restores actual %s data, fsyncs a tracked root cut and recovers it after reopen', async (compression) => {
    const f = await ready(compression)
    expect(f.prior).toEqual({ state: 'none' })
    await expect(f.view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
    const active = command(f)
    expect(active.settle(active.promptOperationId, 'done')).toBe(true)
    const result = await active.result
    expect(result).toMatchObject({ state: 'cut', durable: true, cut: { operations: 1, certifies: 'tracked-operations' } })
    const bytes = await readFile(f.path)
    const text = (compression === 'zstd' ? zstdDecompressSync(bytes) : bytes).toString()
    expect(text).toContain('"type":"managed-command/record"')
    f.detach(); await f.data.close()
    const next = await f.restore()
    const prior = await createSessionCommandJournal(next.session, f.ctx.sessionPersistence)
    expect(prior).toMatchObject({ status: 'ready', prior: { state: 'cut', ref, cut: { operations: 1 } } })
    await expect(next.view.acknowledge()).rejects.toMatchObject({ code: 'SESSION_DURABLE_LOG_ROUTE_GAP' })
  })

  it('keeps root-only inbox recovery free of participant random reads', async () => {
    const f = await fixture('none', [
      { type: 'agent/inbox/spliced', seq: SessionSeq(2), time: 3,
        data: { target: 'next-turn', start: 0, inserted: [] } },
    ])
    const reads = vi.spyOn(f.session, 'readEvents')
    expect(await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)).toMatchObject({
      status: 'ready', prior: { state: 'none' },
    })
    expect(reads.mock.calls).toEqual([[SessionLogOffset(f.session.seq - 1), f.session.seq]])
  })

  it('commits the exact measured immutable envelope once despite caller mutation and clock change', async () => {
    const f = await ready()
    const record = { ...opened(), deadlineAt: 10000 }
    const clock = vi.spyOn(Date, 'now').mockReturnValue(123)
    const before = f.session.seq
    const count = f.journal.encodedBytes(record)
    record.deadlineAt = 99
    clock.mockReturnValue(456)
    expect(f.journal.append(record)).toBe(before)
    expect(await f.journal.flush()).toBe(true)
    const row = (await readFile(f.path, 'utf8')).trimEnd().split('\n').at(-1)! + '\n'
    expect(Buffer.byteLength(row)).toBe(count)
    expect(JSON.parse(row)).toMatchObject({ time: 123, data: { deadlineAt: 10000 } })
    expect(() => f.journal.append(record)).toThrow()
  })

  it.each(['sequence', 'attachment', 'closing', 'foreign-source'] as const)('refuses %s changes between preparation and commit with no managed mutation', async (change) => {
    const f = await ready(), record = opened()
    f.journal.encodedBytes(record)
    if (change === 'sequence') f.session.append('turn/start', { turn: 2 })
    if (change === 'attachment') f.detach()
    if (change === 'closing') await f.data.close()
    if (change === 'foreign-source') f.handle.bindSource(await foreignSession())
    const before = f.session.seq
    expect(() => f.journal.append(record)).toThrow()
    expect(f.session.seq).toBe(before)
    expect(() => f.journal.append(record)).toThrow()
  })

  it('refuses double preparation and wrong-record consumption without an append', async () => {
    const f = await ready(), a = opened(), b = opened(), before = f.session.seq
    f.journal.encodedBytes(a)
    expect(() => f.journal.encodedBytes(b)).toThrow()
    expect(() => f.journal.append(a)).toThrow()
    f.journal.encodedBytes(a)
    expect(() => f.journal.append(b)).toThrow()
    expect(() => f.journal.append(a)).toThrow()
    expect(f.session.seq).toBe(before)
  })

  it.each(['open', 'abandoned'] as const)('returns no journal for retained %s history after actual persisted restore', async (kind) => {
    const extra: SessionEvent[] = [{ type: 'managed-command/record', seq: SessionSeq(2), time: 3, data: opened() }]
    if (kind === 'abandoned') extra.push({ type: 'managed-command/record', seq: SessionSeq(3), time: 4,
      data: parseManagedCommandRecord({ ref, op: 'abandoned', byLaunchId: 'later' }) })
    const f = await fixture('none', extra)
    expect(await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)).toEqual({
      status: 'unresolved', prior: { state: 'unresolved', ref, abandoned: kind === 'abandoned' },
    })
  })

  it.each([
    { kind: 'activation', childId: 'child' }, { kind: 'job', sessionId: 'foreign', jobId: 'j' },
    { kind: 'delivery', sessionId: 'foreign', messageId: 'm' },
  ])('refuses nonroot participant $kind before mutation', async (subject) => {
    const f = await ready(), before = f.session.seq
    const record = parseManagedCommandRecord({ ref, op: 'admitted', operationId: 'o', cause: { kind: 'prompt', requestId: 'request' }, subject })
    expect(() => f.journal.encodedBytes(record)).toThrow()
    expect(f.session.seq).toBe(before)
  })

  it('does not certify a cut while actual fsync is held', async () => {
    const f = await ready(), proto = await prototype(f.path), original = proto.sync
    const entered = barrier(), resume = barrier()
    let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: typeof proto) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return original.call(this)
    })
    const active = command(f); active.settle(active.promptOperationId, 'done')
    let settled = false; void active.result.then(() => { settled = true })
    try { await entered.promise; expect(settled).toBe(false) } finally { resume.release() }
    expect(await active.result).toMatchObject({ state: 'cut', durable: true })
  })

  it('actual rejected fsync keeps the command unresolved', async () => {
    const f = await ready(), proto = await prototype(f.path)
    const spy = vi.spyOn(proto, 'sync').mockRejectedValueOnce(new Error('owned fsync failure'))
    const active = command(f); active.settle(active.promptOperationId, 'done')
    expect(await active.result).toEqual({ state: 'unresolved', code: 'flush-failed' })
    spy.mockRestore()
  })

  it('suppresses ACK success if the Session advances during actual held fsync', async () => {
    const f = await ready(), proto = await prototype(f.path), original = proto.sync
    const entered = barrier(), resume = barrier(); let held = false
    vi.spyOn(proto, 'sync').mockImplementation(async function (this: typeof proto) {
      if (!held) { held = true; entered.release(); await resume.promise }
      return original.call(this)
    })
    append(f.journal, opened())
    const pending = f.journal.flush()
    try { await entered.promise; f.session.append('turn/start', { turn: 2 }) } finally { resume.release() }
    expect(await pending).toBe(false)
  })

  it('refuses absent recovery, closing and foreign same-ID writers', async () => {
    const f = await fixture()
    const foreign = await foreignSession()
    await expect(createSessionCommandJournal(foreign, f.ctx.sessionPersistence)).rejects.toMatchObject({ code: 'MANAGED_COMMAND_JOURNAL' })
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue({ encodedEntry: f.view.encodedEntry, acknowledge: f.view.acknowledge })
    await expect(createSessionCommandJournal(f.session, f.ctx.sessionPersistence)).rejects.toMatchObject({ code: 'MANAGED_COMMAND_JOURNAL' })
    vi.restoreAllMocks(); await f.data.close()
    await expect(createSessionCommandJournal(f.session, f.ctx.sessionPersistence)).rejects.toThrow()
  })

  it('uses current required discriminator and prior V4 readers refuse it', () => {
    const artifact = { header: { version: 4, id: 'root', createdAt: 1, isSeeded: false, delegationDepth: 0 }, inheritedEventCount: 0,
      events: [{ type: 'managed-command/record', seq: 0, time: 1, data: JSON.parse(JSON.stringify(opened())) }] }
    const prior = new Set(KNOWN_SESSION_EVENT_TYPES); prior.delete('managed-command/record')
    expect([...KNOWN_SESSION_EVENT_TYPES].filter(type => !prior.has(type))).toEqual(['managed-command/record'])
    expect(() => restoreReleasedV4Artifact(artifact, prior)).toThrow(/unknown event type/)
    expect(() => sessionFormatCatalogOptions.restoreCurrent(artifact)).not.toThrow()
  })

  it('old known sets refuse the required participant discriminator independently of the record type', () => {
    const artifact = { header: { version: 4, id: 'root', createdAt: 1, isSeeded: false, delegationDepth: 0 }, inheritedEventCount: 0,
      events: [{ type: 'managed-command/participant', seq: 0, time: 1, data: { version: 1, phase: 'reserved', ref,
        operationId: 'op', runId: 'run', rootSessionId: 'root', parentSessionId: 'root', childSessionId: 'child',
        initialMessageId: 'initial', callId: 'call', rootCallId: 'call' } }] }
    const prior = new Set(KNOWN_SESSION_EVENT_TYPES); prior.delete('managed-command/participant')
    expect(prior.has('managed-command/record')).toBe(true)
    expect(() => restoreReleasedV4Artifact(artifact, prior)).toThrow(/unknown event type/)
    expect(() => sessionFormatCatalogOptions.restoreCurrent(artifact)).not.toThrow()
  })

  it('rejects malformed required data after normal restore rather than treating it as ordinary history', async () => {
    const f = await fixture()
    f.detach(); await f.data.close()
    await appendFile(f.path, JSON.stringify({ type: 'managed-command/record', seq: 3, time: 4, data: { op: 'invented' } }) + '\n')
    const next = await f.restore()
    await expect(createSessionCommandJournal(next.session, f.ctx.sessionPersistence)).rejects.toMatchObject({ code: 'MANAGED_COMMAND_FORMAT' })
  })
  it.each(['abort', 'mutation', 'artifact'] as const)('joins the owned reader and suppresses readiness after inter-yield %s', async (change) => {
    const f = await fixture(), abort = new AbortController()
    const original = f.view.recoveryEntries!
    let joined = false, changed = false
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue({ ...f.view,
      async *recoveryEntries(options) {
        try {
          for await (const row of original(options)) {
            yield row
            if (!changed) {
              changed = true
              if (change === 'abort') abort.abort(new Error('owned recovery cancelled'))
              if (change === 'mutation') await f.handle.flush()
              if (change === 'artifact') await appendFile(f.path, ' ')
            }
          }
        } finally { joined = true }
      },
    })
    const before = f.session.seq
    await expect(createSessionCommandJournal(f.session, f.ctx.sessionPersistence, { signal: abort.signal })).rejects.toThrow()
    expect(joined).toBe(true)
    expect(f.session.seq).toBe(before)
  })

  it('stops at abandoned evidence and joins without pulling an unbounded tail', async () => {
    const extra: SessionEvent[] = [
      { type: 'managed-command/record', seq: SessionSeq(2), time: 3, data: opened() },
      { type: 'managed-command/record', seq: SessionSeq(3), time: 4,
        data: parseManagedCommandRecord({ ref, op: 'abandoned', byLaunchId: 'later' }) },
    ]
    const f = await fixture('none', extra), original = f.view.recoveryEntries!
    let reads = 0, joined = false
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue({ ...f.view,
      async *recoveryEntries(options) {
        try {
          for await (const row of original(options)) {
            if (++reads > 4) throw new Error('tail must not be requested')
            yield row
          }
        } finally { joined = true }
      },
    })
    const result = await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)
    expect(result.status).toBe('unresolved')
    expect('journal' in result).toBe(false)
    expect(reads).toBe(4); expect(joined).toBe(true)
  })

  it.each([
    { op: 'turn-started', sessionId: 'foreign', startSeq: 1, messageId: 'm', operationId: 'o' },
    { op: 'turn-ended', sessionId: 'foreign', startSeq: 1, endSeq: 2 },
    { op: 'admitted', operationId: 'o', cause: { kind: 'tool', sessionId: 'foreign', turnStartSeq: 1, callId: 't', rootCallId: 't' }, subject: { kind: 'goal', goalId: 'g', revision: 1 } },
    { op: 'cut', kind: 'quiescent', certifies: 'tracked-operations', throughSeq: 2, operations: 1,
      turns: [{ sessionId: 'foreign', startSeq: 1, endSeq: 2, messageId: 'm', operationId: 'o' }] },
  ])('refuses foreign root references in $op', async (body) => {
    const f = await ready(), before = f.session.seq
    expect(() => f.journal.encodedBytes(parseManagedCommandRecord({ ...body, ref }))).toThrow()
    expect(f.session.seq).toBe(before)
  })

  it('does not accept a copied event as the exact prepared end ACK', async () => {
    const f = await fixture(), original = f.view.acknowledge
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue({ ...f.view,
      async acknowledge() { const ack = await original(); return { ...ack, through: { ...ack.through } } },
    })
    const recovered = await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)
    if (recovered.status !== 'ready') throw new Error('unexpected prior')
    append(recovered.journal, opened())
    expect(await recovered.journal.flush()).toBe(false)
  })

  it.each(['closing', 'foreign-source'] as const)('refuses %s during the last awaited owning ACK', async (change) => {
    const f = await fixture(), original = f.view.acknowledge
    vi.spyOn(f.ctx.sessionPersistence, 'durableLog').mockReturnValue({ ...f.view,
      async acknowledge() {
        const ack = await original()
        if (change === 'closing') await f.data.close()
        else f.handle.bindSource(await foreignSession())
        return ack
      },
    })
    const result = await createSessionCommandJournal(f.session, f.ctx.sessionPersistence)
    if (result.status !== 'ready') throw new Error('unexpected prior')
    append(result.journal, opened())
    await expect(result.journal.flush()).rejects.toThrow()
  })

})
