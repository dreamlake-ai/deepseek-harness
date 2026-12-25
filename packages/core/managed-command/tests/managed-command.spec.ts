import { brandNumber, brandString } from '@deepseek-ai/dsh-brand'
import type { MessageId, ToolCallId } from '@deepseek-ai/dsh-llm'
import type { SessionId, SessionSeq } from '@deepseek-ai/dsh-session'
import { describe, expect, it, vi } from 'vitest'
import {
  MANAGED_COMMAND_LIMITS as LIMITS,
  ManagedCommandFormatError,
  ManagedCommandRoot,
  parseManagedCommandRecord,
  parseManagedCommandParticipant,
  parseOpenCommandRequest,
  parsePermitAnswer,
  parseStopCommandRequest,
  recoverPriorCommand,
  createPriorCommandRecovery,
  createEncodedPriorCommandRecovery,
  recoverEncodedPriorCommand,
} from '../src/index.ts'
import type {
  CommandLaunchId,
  CommandRef,
  ManagedCommand,
  ManagedCommandRecord,
  ManagedCommandParticipant,
  OperationId,
  OperationSubject,
  PermitDecision,
  PermitEffect,
  PermitIdentity,
  PriorCommandState,
  StopCause,
  StopId,
} from '../src/index.ts'

const root = brandString<SessionId>('root')
const at = (value: number): SessionSeq => brandNumber<SessionSeq>(value)
const message = (value: string): MessageId => brandString<MessageId>(value)
const delivery = (id: string): OperationSubject => ({ kind: 'delivery', sessionId: root, messageId: message(id) })
const job = (id: string): OperationSubject => parseSubject({ kind: 'job', sessionId: 'root', jobId: id })
const reference = (suffix = '1'): CommandRef => parseOpenCommandRequest({
  ref: { version: 1, commandId: `command-${suffix}`, requestId: `request-${suffix}`, attemptId: 'attempt', launchId: 'launch' },
  deadlineAt: 1, messageId: 'prompt',
}).ref

function parseSubject(subject: object): OperationSubject {
  const record = parseManagedCommandRecord({
    ref: { version: 1, commandId: 'c', requestId: 'r', attemptId: 'a', launchId: 'l' },
    op: 'admitted', operationId: 'o', cause: { kind: 'prompt', requestId: 'r' }, subject,
  })
  if (record.op !== 'admitted') throw new Error('unexpected record')
  return record.subject
}

class FakeClock {
  wall = 1_000_000
  monotonic = 0
  readonly timers = new Set<{ due: number; callback: () => void }>()
  wallNow = (): number => this.wall
  monotonicNow = (): number => this.monotonic
  schedule = (delay: number, callback: () => void): (() => void) => {
    const timer = { due: this.monotonic + delay, callback }
    this.timers.add(timer)
    return () => { this.timers.delete(timer) }
  }

  /** Advance time in timer order; `wallDelta` can differ to model wall-clock changes. */
  advance(ms: number, wallDelta = ms): void {
    this.wall += wallDelta
    this.elapse(ms)
  }

  /** Move elapsed time and run due timers. */
  elapse(ms: number): void {
    const end = this.monotonic + ms
    for (;;) {
      const next = [...this.timers].filter(timer => timer.due <= end).sort((a, b) => a.due - b.due)[0]
      if (next === undefined) break
      this.monotonic = Math.max(this.monotonic, next.due)
      this.timers.delete(next)
      next.callback()
    }
    this.monotonic = end
  }
}

const envelope = (record: ManagedCommandRecord, seq: number): string =>
  `${JSON.stringify({ type: 'managed-command/record', seq, time: 1_000_000, data: record })}\n`

class FakeJournal {
  readonly records: ManagedCommandRecord[] = []
  readonly flushes: PromiseWithResolvers<boolean>[] = []
  bytes = 0
  deferred = false
  measure = (record: ManagedCommandRecord): number => Buffer.byteLength(envelope(record, this.records.length))
  onAppend: (record: ManagedCommandRecord) => void = () => {}
  encodedBytes = (record: ManagedCommandRecord): number => this.measure(record)
  append = (record: ManagedCommandRecord): SessionSeq => {
    this.onAppend(record)
    this.bytes += this.measure(record)
    this.records.push(record)
    return at(this.records.length - 1)
  }

  position = (): SessionSeq => at(this.records.length - 1)
  flush = (): Promise<boolean> => {
    const barrier = Promise.withResolvers<boolean>()
    this.flushes.push(barrier)
    if (!this.deferred) barrier.resolve(true)
    return barrier.promise
  }

  ops(): string[] { return this.records.map(record => record.op) }
}

function harness(options: { deadlineIn?: number; prior?: PriorCommandState } = {}) {
  const clock = new FakeClock()
  const journal = new FakeJournal()
  const requests: PermitIdentity[] = []
  const authority = { publish: (request: PermitIdentity): void => { requests.push(request) } }
  const slot = new ManagedCommandRoot(root, { clock, journal, authority }, options.prior ?? { state: 'none' })
  const abort = new AbortController()
  const opened = slot.open({ ref: reference(), deadlineAt: clock.wall + (options.deadlineIn ?? 60_000), messageId: message('prompt') }, abort)
  if (!opened.opened) throw new Error(opened.code)
  const command = opened.command
  return {
    clock, journal, requests, authority, slot, abort, command, prompt: command.promptOperationId,
    stop: (cause: StopCause = 'user-cancel', id = 'stop') => command.stop({ ref: command.ref, stopId: brandString<StopId>(id), cause }),
    admit: (parent: OperationId, subject: OperationSubject = delivery('next')) => admitted(command, parent, subject),
  }
}

function admitted(command: ManagedCommand, parent: OperationId, subject: OperationSubject): OperationId {
  const outcome = command.admit({ kind: 'operation', operationId: parent }, subject)
  if (!outcome.admitted) throw new Error(outcome.code)
  return outcome.operationId
}

type Harness = ReturnType<typeof harness>

function lastRequest(h: Harness): PermitIdentity {
  const request = h.requests.at(-1)
  if (request === undefined) throw new Error('no permit request')
  return request
}

async function grant(h: Harness, effect: PermitEffect = 'model', id = h.prompt): Promise<PermitIdentity> {
  const decision = h.command.requestPermit(id, effect)
  expect(h.command.answerPermit({ ...lastRequest(h), allow: true })).toBe(true)
  const settled = await decision
  if (!settled.granted) throw new Error(settled.code)
  return settled.permit
}

const unresolved = (code: string): object => ({ state: 'unresolved', code })
const settle = async (): Promise<void> => { for (let i = 0; i < 10; i++) await Promise.resolve() }

describe('causal operations and completion', () => {
  it('stays open across a job handoff and certifies only the tracked operations', async () => {
    const h = harness()
    expect(h.command.startTurn({ sessionId: root, startSeq: at(5), messageId: message('prompt'), operationId: h.prompt })).toEqual({ admitted: true })
    const toolCall = brandString<ToolCallId>('call')
    const cause = { kind: 'tool', sessionId: root, turnStartSeq: at(5), callId: toolCall, rootCallId: toolCall } as const
    const started = h.command.admit(cause, job('job'))
    if (!started.admitted) throw new Error(started.code)
    h.command.settle(h.prompt, 'done')
    expect(h.command.endTurn(root, at(5), at(9))).toBe(true)
    expect(h.command.endTurn(root, at(5), at(9))).toBe(false)
    expect(h.command.admit(cause, job('late'))).toEqual({ admitted: false, code: 'unattributed' })
    const notice = h.admit(started.operationId)
    h.command.settle(started.operationId, 'done')
    expect(h.command.phase).toBe('open')
    h.command.settle(notice, 'done')
    expect(h.command.phase).toBe('sealed')
    const result = await h.command.result
    expect(result).toEqual({
      state: 'cut', durable: true, cutSeq: at(9),
      cut: {
        kind: 'quiescent', certifies: 'tracked-operations', throughSeq: at(8), operations: 3,
        turns: [{ sessionId: root, startSeq: at(5), endSeq: at(9), messageId: message('prompt'), operationId: h.prompt }],
      },
    })
    expect(h.journal.records.map(record => parseManagedCommandRecord(JSON.parse(JSON.stringify(record))))).toEqual(h.journal.records)
    expect(h.clock.timers.size).toBe(0)
  })

  it('refuses a successor after its parent settled, and work without a cause', () => {
    const h = harness()
    const other = h.admit(h.prompt)
    h.command.settle(h.prompt, 'done')
    expect(h.command.settle(h.prompt, 'done')).toBe(false)
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, delivery('late'))).toEqual({ admitted: false, code: 'unattributed' })
    expect(h.command.admit({ kind: 'prompt', requestId: h.command.ref.requestId }, delivery('again'))).toEqual({ admitted: false, code: 'unattributed' })
    const turn = { sessionId: root, startSeq: at(1), messageId: message('m'), operationId: h.prompt }
    expect(h.command.startTurn(turn)).toEqual({ admitted: false, code: 'unattributed' })
    expect(h.command.startTurn({ ...turn, operationId: other })).toEqual({ admitted: true })
    expect(h.command.startTurn({ ...turn, operationId: other })).toEqual({ admitted: false, code: 'duplicate' })
  })

  it('keeps a hold open without polling and releases it once', async () => {
    const h = harness()
    const first = h.command.hold()
    const second = h.command.hold()
    if (!first.admitted || !second.admitted) throw new Error('hold refused')
    h.command.settle(h.prompt, 'done')
    first.release()
    first.release()
    h.clock.advance(10_000)
    expect(h.command.phase).toBe('open')
    expect(h.journal.flushes).toHaveLength(0)
    second.release()
    expect(h.command.hold()).toEqual({ admitted: false, code: 'sealed' })
    expect(await h.command.result).toMatchObject({ state: 'cut' })
  })

  it('closes admission before the first flush and returns only after the cut is flushed', async () => {
    const h = harness()
    h.journal.deferred = true
    let result: object | undefined
    void h.command.result.then((value) => { result = value })
    h.command.settle(h.prompt, 'done')
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, delivery('late'))).toEqual({ admitted: false, code: 'sealed' })
    await settle()
    expect(h.journal.ops()).not.toContain('cut')
    h.journal.flushes[0]?.resolve(true)
    await settle()
    expect(h.journal.ops().at(-1)).toBe('cut')
    expect(h.journal.flushes).toHaveLength(2)
    expect(result).toBeUndefined()
    expect(h.stop()).toBe('cut-sealed')
    expect(h.slot.open({ ref: reference('2'), deadlineAt: h.clock.wall + 1, messageId: message('m') }, new AbortController()))
      .toEqual({ opened: false, code: 'busy' })
    h.journal.flushes[1]?.resolve(true)
    await settle()
    expect(result).toMatchObject({ state: 'cut', durable: true })
    expect(h.stop()).toBe('cut')
  })

  it.each([
    ['work', 0, 'false'], ['work', 0, 'throw'], ['cut', 1, 'false'], ['cut', 1, 'throw'],
  ] as const)('never completes when the %s flush (%i) reports %s', async (_name, index, outcome) => {
    const h = harness()
    h.journal.deferred = true
    h.command.settle(h.prompt, 'done')
    if (index === 1) {
      h.journal.flushes[0]?.resolve(true)
      await settle()
    }
    if (outcome === 'false') h.journal.flushes[index]?.resolve(false)
    else h.journal.flushes[index]?.reject(new Error('disk'))
    expect(await h.command.result).toEqual(unresolved('flush-failed'))
    expect(h.command.phase).toBe('unresolved')
    expect(h.command.settle(h.prompt, 'done')).toBe(false)
    expect(h.slot.open({ ref: reference('2'), deadlineAt: h.clock.wall + 1, messageId: message('m') }, new AbortController()))
      .toEqual({ opened: false, code: 'prior-unresolved' })
  })

  it('contains a failed position read before the cut', async () => {
    const h = harness()
    h.journal.position = () => { throw new Error('closed') }
    h.command.settle(h.prompt, 'done')
    expect(await h.command.result).toEqual(unresolved('append-failed'))
  })

  it('treats lost work as permanently unresolved and aborts the rest', async () => {
    const h = harness()
    const lost = h.admit(h.prompt, job('job'))
    expect(h.command.settle(lost, 'lost')).toBe(true)
    expect(await h.command.result).toEqual(unresolved('operation-lost'))
    expect(h.abort.signal.aborted).toBe(true)
    expect(h.command.hold()).toEqual({ admitted: false, code: 'unresolved' })
    expect(h.stop()).toBe('unresolved')
  })
})

describe('stop', () => {
  it('wins when it precedes the last settlement', async () => {
    const h = harness()
    expect(h.stop()).toBe('stopping')
    expect(h.abort.signal.aborted).toBe(true)
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, delivery('x'))).toEqual({ admitted: false, code: 'sealed' })
    expect(h.stop('needs-human', 'other')).toBe('stopping')
    h.command.settle(h.prompt, 'stopped')
    expect(await h.command.result).toMatchObject({ state: 'cut', cut: { kind: 'stopped' } })
    expect(h.journal.records.filter(record => record.op === 'stopping')).toMatchObject([{ stopId: 'stop', cause: 'user-cancel' }])
  })

  it('loses when the last settlement precedes it', async () => {
    const h = harness()
    h.command.settle(h.prompt, 'done')
    expect(h.stop()).toBe('cut-sealed')
    expect(await h.command.result).toMatchObject({ state: 'cut', cut: { kind: 'quiescent' } })
    expect(h.abort.signal.aborted).toBe(false)
    expect(h.journal.ops()).not.toContain('stopping')
  })

  it('accepts a settlement made synchronously by an abort listener', async () => {
    const h = harness()
    h.abort.signal.addEventListener('abort', () => { h.command.settle(h.prompt, 'stopped') })
    expect(h.stop()).toBe('cut-sealed')
    expect(await h.command.result).toMatchObject({ state: 'cut', cut: { kind: 'stopped' } })
  })

  it('reports unsettled work after the owner finished draining, and ignores a late settlement', async () => {
    const h = harness()
    h.command.concludeStop()
    expect(h.command.phase).toBe('open')
    h.stop()
    h.clock.advance(1_000_000)
    expect(h.command.phase).toBe('stopping')
    h.command.concludeStop()
    expect(h.command.settle(h.prompt, 'stopped')).toBe(false)
    expect(await h.command.result).toEqual(unresolved('work-unsettled'))
  })

  it('ignores a stop for another command', () => {
    const h = harness()
    expect(h.command.stop({ ref: reference('2'), stopId: brandString<StopId>('s'), cause: 'user-cancel' })).toBe('wrong-command')
    expect(h.command.phase).toBe('open')
  })

  it('aborts work even when the stop record cannot be appended', async () => {
    const h = harness()
    h.journal.onAppend = () => { throw new Error('closed') }
    expect(h.stop()).toBe('unresolved')
    expect(h.abort.signal.aborted).toBe(true)
    expect(h.command.failure).toMatchObject({ code: 'append-failed', error: { message: 'closed' } })
  })
})

describe('deadline', () => {
  it('stops at the exact deadline', () => {
    const h = harness({ deadlineIn: 100 })
    h.clock.advance(99)
    expect(h.command.phase).toBe('open')
    h.clock.advance(1)
    expect(h.command.phase).toBe('stopping')
    expect(h.command.hold()).toEqual({ admitted: false, code: 'deadline-exceeded' })
    expect(h.journal.records.at(-1)).toMatchObject({ op: 'stopping', cause: 'deadline-exceeded' })
  })

  it('gains no time from a wall clock that moves back, even after moving ahead', () => {
    const h = harness({ deadlineIn: 100 })
    h.clock.advance(0, 60)
    h.command.hold()
    h.clock.advance(39, -50_000)
    expect(h.command.phase).toBe('open')
    h.clock.monotonic += 1
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, delivery('x'))).toEqual({ admitted: false, code: 'deadline-exceeded' })
  })

  it('checks a granted permit against the deadline before the effect', async () => {
    const h = harness({ deadlineIn: 100 })
    const permit = await grant(h)
    h.clock.wall += 100
    const effect = vi.fn()
    expect(h.command.dispatch(permit, effect)).toEqual({ dispatched: false, code: 'deadline-exceeded' })
    expect(effect).not.toHaveBeenCalled()
  })

  it('does not report quiescence for a settlement that arrives at the deadline', async () => {
    const h = harness({ deadlineIn: 100 })
    h.clock.wall += 100
    h.command.settle(h.prompt, 'done')
    expect(await h.command.result).toMatchObject({ state: 'cut', cut: { kind: 'stopped' } })
  })

  it('rearms a deadline beyond the longest supported timer', () => {
    const h = harness({ deadlineIn: 3_000_000_000 })
    h.clock.advance(2_147_483_647)
    expect(h.command.phase).toBe('open')
    h.clock.advance(3_000_000_000 - 2_147_483_647)
    expect(h.command.phase).toBe('stopping')
  })
})

describe('permits', () => {
  it('starts one effect for one exact grant', async () => {
    const h = harness()
    const permit = await grant(h)
    expect(h.command.answerPermit({ ...permit, allow: true })).toBe(false)
    const effect = vi.fn((signal: AbortSignal) => signal)
    expect(h.command.dispatch({ ...permit, effect: 'tool' }, effect)).toEqual({ dispatched: false, code: 'not-granted' })
    expect(h.command.dispatch({ ...permit, ref: reference('2') }, effect)).toEqual({ dispatched: false, code: 'not-granted' })
    expect(h.command.dispatch({ ...permit, operationId: h.admit(h.prompt) }, effect)).toEqual({ dispatched: false, code: 'not-granted' })
    expect(effect).not.toHaveBeenCalled()
    expect(h.command.dispatch(permit, effect)).toEqual({ dispatched: true, value: h.abort.signal })
    expect(h.command.dispatch(permit, effect)).toEqual({ dispatched: false, code: 'not-granted' })
    expect(effect).toHaveBeenCalledTimes(1)
  })

  it('keeps a permit spent when its effect throws', async () => {
    const h = harness()
    const permit = await grant(h)
    expect(() => h.command.dispatch(permit, () => { throw new Error('socket') })).toThrow('socket')
    expect(h.command.dispatch(permit, vi.fn())).toEqual({ dispatched: false, code: 'not-granted' })
  })

  it('ignores answers for another command, operation, or effect', async () => {
    const h = harness()
    const other = h.admit(h.prompt)
    const decision = h.command.requestPermit(h.prompt, 'model')
    const request = lastRequest(h)
    expect(h.command.answerPermit({ ...request, ref: reference('2'), allow: true })).toBe(false)
    expect(h.command.answerPermit({ ...request, operationId: other, allow: true })).toBe(false)
    expect(h.command.answerPermit({ ...request, effect: 'tool', allow: true })).toBe(false)
    expect(h.command.dispatch(request, vi.fn())).toEqual({ dispatched: false, code: 'not-granted' })
    expect(h.command.answerPermit({ ...request, allow: true })).toBe(true)
    expect(await decision).toMatchObject({ granted: true })
  })

  it('prevents the effect and stops after a refusal', async () => {
    const h = harness()
    const decision = h.command.requestPermit(h.prompt, 'model')
    const request = lastRequest(h)
    expect(h.command.answerPermit({ ...request, allow: false })).toBe(true)
    expect(await decision).toEqual({ granted: false, code: 'refused' })
    expect(h.command.answerPermit({ ...request, allow: true })).toBe(false)
    const effect = vi.fn()
    expect(h.command.dispatch(request, effect)).toEqual({ dispatched: false, code: 'sealed' })
    expect(effect).not.toHaveBeenCalled()
    expect(h.journal.records.at(-1)).toMatchObject({ op: 'stopping', cause: 'lease-lost' })
    expect(await h.command.requestPermit(h.prompt, 'model')).toEqual({ granted: false, code: 'sealed' })
  })

  it('revokes an unused grant on a later refusal or a stop', async () => {
    for (const revoke of ['refusal', 'stop']) {
      const h = harness()
      const permit = await grant(h)
      if (revoke === 'refusal') expect(h.command.answerPermit({ ...permit, allow: false })).toBe(true)
      else h.stop()
      const effect = vi.fn()
      expect(h.command.dispatch(permit, effect)).toEqual({ dispatched: false, code: 'sealed' })
      expect(effect).not.toHaveBeenCalled()
    }
  })

  it('times out after 5000 ms and ignores the late answer', async () => {
    const h = harness()
    const decision = h.command.requestPermit(h.prompt, 'tool')
    h.clock.advance(4999)
    expect(h.command.phase).toBe('open')
    h.clock.advance(1)
    expect(await decision).toEqual({ granted: false, code: 'timed-out' })
    expect(h.command.phase).toBe('stopping')
    expect(h.command.answerPermit({ ...lastRequest(h), allow: true })).toBe(false)
  })

  it('refuses an answer that arrives after expiry but before its timer runs', async () => {
    const h = harness()
    const decision = h.command.requestPermit(h.prompt, 'tool')
    h.clock.monotonic += 5000
    expect(h.command.answerPermit({ ...lastRequest(h), allow: true })).toBe(false)
    expect(await decision).toEqual({ granted: false, code: 'timed-out' })
  })

  it('clips the wait to the command deadline', async () => {
    const h = harness({ deadlineIn: 100 })
    const decision = h.command.requestPermit(h.prompt, 'model')
    h.clock.advance(100)
    expect(await decision).toEqual({ granted: false, code: 'deadline-exceeded' })
    expect(h.journal.records.at(-1)).toMatchObject({ cause: 'deadline-exceeded' })
  })

  it('expires an unused grant with and without its timer', async () => {
    const h = harness()
    const effect = vi.fn()
    const first = await grant(h)
    h.clock.monotonic += 5000
    expect(h.command.dispatch(first, effect)).toEqual({ dispatched: false, code: 'timed-out' })
    const second = await grant(h)
    h.clock.advance(5000)
    expect(h.command.dispatch(second, effect)).toEqual({ dispatched: false, code: 'not-granted' })
    expect(effect).not.toHaveBeenCalled()
    expect(h.command.phase).toBe('open')
  })

  it('stops when the authority cannot receive a request', async () => {
    const h = harness()
    h.authority.publish = () => { throw new Error('disconnected') }
    expect(await h.command.requestPermit(h.prompt, 'model')).toEqual({ granted: false, code: 'authority-unreachable' })
    expect(h.command.phase).toBe('stopping')
  })

  it('binds job and activation effects to their operations and revokes them on settlement', async () => {
    const h = harness()
    const work = h.admit(h.prompt, job('job'))
    expect(await h.command.requestPermit(h.prompt, 'job')).toEqual({ granted: false, code: 'effect-mismatch' })
    expect(await h.command.requestPermit(work, 'activation')).toEqual({ granted: false, code: 'effect-mismatch' })
    const permit = await grant(h, 'job', work)
    h.command.settle(work, 'not-started')
    expect(h.command.dispatch(permit, vi.fn())).toEqual({ dispatched: false, code: 'operation-closed' })
  })

  it('refuses effects after an external abort', async () => {
    const h = harness()
    const permit = await grant(h)
    h.abort.abort()
    const effect = vi.fn()
    expect(h.command.dispatch(permit, effect)).toEqual({ dispatched: false, code: 'unresolved' })
    expect(effect).not.toHaveBeenCalled()
    expect(await h.command.result).toEqual(unresolved('aborted-externally'))
  })
})

describe('internal adapter validation', () => {
  it.each([NaN, -1, 0, 1.5, Infinity, Number.MAX_SAFE_INTEGER + 1])('refuses invalid encoded size %s before appending', (bytes) => {
    const h = harness()
    const before = h.journal.records.length
    h.journal.measure = () => bytes
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, job('blocked'))).toEqual({ admitted: false, code: 'unresolved' })
    expect(h.journal.records).toHaveLength(before)
    expect(h.abort.signal.aborted).toBe(true)
  })

  it('does not certify a backwards or equal end position', async () => {
    const h = harness()
    h.command.startTurn({ sessionId: root, startSeq: at(5), messageId: message('m'), operationId: h.prompt })
    const before = h.journal.records.length
    expect(h.command.endTurn(root, at(5), at(4))).toBe(false)
    expect(h.command.endTurn(root, at(5), at(5))).toBe(false)
    expect(h.journal.records).toHaveLength(before)
    h.command.settle(h.prompt, 'done')
    expect(h.command.phase).toBe('open')
    expect(h.command.endTurn(root, at(5), at(6))).toBe(true)
    expect((await h.command.result).state).toBe('cut')
  })

  it('snapshots and freezes the opening reference', () => {
    const clock = new FakeClock()
    const request = { ref: reference(), deadlineAt: clock.wall + 60_000, messageId: message('prompt') }
    const slot = new ManagedCommandRoot(root, { clock, journal: new FakeJournal(), authority: { publish: () => {} } }, { state: 'none' })
    const opened = slot.open(request, new AbortController())
    if (!opened.opened) throw new Error(opened.code)
    Object.assign(request.ref, { requestId: 'changed' })
    expect(opened.command.ref.requestId).toBe('request-1')
    expect(Object.isFrozen(opened.command.ref)).toBe(true)
  })
})

describe('capacity', () => {
  it('admits 2048 operations and fails on the next one', async () => {
    const h = harness()
    for (let i = 1; i < LIMITS.operations; i++) h.admit(h.prompt)
    expect(h.command.phase).toBe('open')
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, delivery('x'))).toEqual({ admitted: false, code: 'unresolved' })
    expect(await h.command.result).toEqual(unresolved('capacity-exceeded'))
    expect(h.abort.signal.aborted).toBe(true)
  })

  it('admits 256 turns, counting ended ones, and fails on the next one', () => {
    const h = harness()
    const turn = (seq: number) => h.command.startTurn({ sessionId: root, startSeq: at(seq), messageId: message('m'), operationId: h.prompt })
    for (let i = 0; i < LIMITS.turns; i++) {
      expect(turn(i)).toEqual({ admitted: true })
      h.command.endTurn(root, at(i), at(i))
    }
    expect(turn(LIMITS.turns)).toEqual({ admitted: false, code: 'unresolved' })
    expect(h.abort.signal.aborted).toBe(true)
  })

  it('allows 64 outstanding permits and denies all of them on overflow', async () => {
    const h = harness()
    const waits: Promise<PermitDecision>[] = []
    for (let i = 0; i < LIMITS.outstandingPermits; i++) waits.push(h.command.requestPermit(h.prompt, 'model'))
    expect(h.command.phase).toBe('open')
    waits.push(h.command.requestPermit(h.prompt, 'model'))
    expect(await Promise.all(waits)).toEqual(waits.map(() => ({ granted: false, code: 'unresolved' })))
    expect(h.requests).toHaveLength(LIMITS.outstandingPermits)
    expect(h.command.failure?.code).toBe('capacity-exceeded')
    expect(h.abort.signal.aborted).toBe(true)
  })

  it.each([[0, 'cut'], [1, 'unresolved']] as const)('counts the cut toward 4 MiB of encoded entries (excess %i)', async (excess, state) => {
    const h = harness()
    const { round: _round, ...subject } = { kind: 'delivery', sessionId: root, messageId: message('消息🙂'), round: 0 } as const
    const work = h.admit(h.prompt, subject)
    const stored = h.journal.records.map((record, seq) => envelope(record, seq)).join('')
    expect(h.journal.bytes).toBe(new TextEncoder().encode(stored).length)
    expect(h.journal.bytes).toBeGreaterThan(stored.length)
    h.command.settle(work, 'done')
    const exact = h.journal.measure
    h.journal.measure = record => record.op === 'cut' ? LIMITS.encodedBytes - h.journal.bytes + excess : exact(record)
    h.command.settle(h.prompt, 'done')
    expect(await h.command.result).toMatchObject(state === 'cut' ? { state } : unresolved('capacity-exceeded'))
    expect(h.journal.ops().includes('cut')).toBe(state === 'cut')
  })

  it('reaches the byte ceiling with real multibyte entries and never exceeds it', () => {
    const h = harness()
    const wide = delivery('🙂'.repeat(128))
    // Large metadata makes the envelope, not the payload, dominate the total.
    h.journal.measure = record => Buffer.byteLength(envelope(record, h.journal.records.length)) + 8192
    let outcome = h.command.admit({ kind: 'operation', operationId: h.prompt }, wide)
    while (outcome.admitted) outcome = h.command.admit({ kind: 'operation', operationId: h.prompt }, wide)
    expect(h.command.failure?.code).toBe('capacity-exceeded')
    expect(h.journal.records.length).toBeLessThan(LIMITS.operations)
    expect(h.journal.bytes).toBeLessThanOrEqual(LIMITS.encodedBytes)
    expect(h.journal.bytes + 8192 + 2048).toBeGreaterThan(LIMITS.encodedBytes)
  })

  it('leaves the command unresolved when a record cannot be appended', () => {
    const h = harness()
    h.journal.onAppend = () => { throw new Error('closed') }
    expect(h.command.admit({ kind: 'operation', operationId: h.prompt }, job('job'))).toEqual({ admitted: false, code: 'unresolved' })
    for (const attempt of [
      (x: Harness) => x.command.settle(x.prompt, 'done'),
      (x: Harness) => x.command.startTurn({ sessionId: root, startSeq: at(2), messageId: message('m'), operationId: x.prompt }),
      (x: Harness) => x.command.endTurn(root, at(1), at(2)),
    ]) {
      const next = harness()
      next.command.startTurn({ sessionId: root, startSeq: at(1), messageId: message('m'), operationId: next.prompt })
      next.journal.onAppend = () => { throw new Error('closed') }
      attempt(next)
      expect(next.command.failure?.code).toBe('append-failed')
    }
  })
})

describe('root slot and recovery', () => {
  const next = (h: Harness, ref: CommandRef, deadlineIn = 1000) =>
    h.slot.open({ ref, deadlineAt: h.clock.wall + deadlineIn, messageId: message('m') }, new AbortController())

  it('runs one command at a time and recognizes the latest request identity', async () => {
    const h = harness()
    expect(next(h, reference('2'))).toEqual({ opened: false, code: 'busy' })
    expect(next(h, reference())).toEqual({ opened: false, code: 'duplicate-request' })
    expect(next(h, { ...reference('2'), requestId: reference().requestId })).toEqual({ opened: false, code: 'request-conflict' })
    h.command.settle(h.prompt, 'done')
    await h.command.result
    expect(next(h, reference('2'), 0)).toEqual({ opened: false, code: 'deadline-exceeded' })
    expect(next(h, reference('2'))).toMatchObject({ opened: true })
    expect(h.slot.current?.ref).toEqual(reference('2'))
  })

  it('refuses the prompt when opening cannot be recorded', async () => {
    const h = harness()
    h.command.settle(h.prompt, 'done')
    await h.command.result
    h.journal.onAppend = () => { throw new Error('closed') }
    expect(next(h, reference('2'))).toEqual({ opened: false, code: 'unresolved' })
    expect(next(h, reference('3'))).toEqual({ opened: false, code: 'prior-unresolved' })
  })

  it('recovers a stored cut, and keeps an abandoned command unresolved', async () => {
    const h = harness()
    h.command.startTurn({ sessionId: root, startSeq: at(1), messageId: message('m'), operationId: h.prompt })
    h.command.endTurn(root, at(1), at(2))
    const open = [...h.journal.records]
    h.command.settle(h.prompt, 'done')
    const result = await h.command.result
    if (result.state !== 'cut') throw new Error(result.code)
    const cut = recoverPriorCommand(h.journal.records)
    expect(cut).toEqual({ state: 'cut', ref: reference(), cut: result.cut })
    expect(recoverPriorCommand([])).toEqual({ state: 'none' })
    expect(harnessOpen(cut, reference())).toEqual({ opened: false, code: 'duplicate-request' })
    expect(harnessOpen(cut, reference('2'))).toMatchObject({ opened: true })

    expect(recoverPriorCommand(open)).toEqual({ state: 'unresolved', ref: reference(), abandoned: false })
    const abandoned: ManagedCommandRecord = { ref: reference(), op: 'abandoned', byLaunchId: brandString<CommandLaunchId>('later') }
    const later = h.journal.records.map((record): ManagedCommandRecord => ({ ...record, ref: reference('2') }))
    const prior = recoverPriorCommand([...open, abandoned, ...later])
    expect(prior).toEqual({ state: 'unresolved', ref: reference(), abandoned: true })
    expect(recoverPriorCommand([...open, ...later, abandoned])).toEqual({ state: 'unresolved', ref: reference(), abandoned: false })
    expect(harnessOpen(prior, reference('3'))).toEqual({ opened: false, code: 'prior-unresolved' })
  })

  function harnessOpen(prior: PriorCommandState, ref: CommandRef) {
    const clock = new FakeClock()
    const slot = new ManagedCommandRoot(root, { clock, journal: new FakeJournal(), authority: { publish: () => {} } }, prior)
    return slot.open({ ref, deadlineAt: clock.wall + 1, messageId: message('m') }, new AbortController())
  }

  it('refuses recovered cuts with substituted turn evidence or a reused settled operation id', async () => {
    const h = harness()
    h.command.startTurn({ sessionId: root, startSeq: at(1), messageId: message('m'), operationId: h.prompt })
    h.command.endTurn(root, at(1), at(2))
    h.command.settle(h.prompt, 'done')
    await h.command.result
    const records = h.journal.records
    const substituted = records.map((record): ManagedCommandRecord => record.op === 'cut' ? { ...record, turns: [] } : record)
    expect(recoverPriorCommand(substituted)).toMatchObject({ state: 'unresolved' })
    const admission = records.find(record => record.op === 'admitted')
    const settlement = records.find(record => record.op === 'settled')
    if (!admission || !settlement) throw new Error('fixture missing operation')
    const reused = records.flatMap((record): ManagedCommandRecord[] => record.op === 'cut'
      ? [admission, settlement, { ...record, operations: record.operations + 1 }] : [record])
    expect(recoverPriorCommand(reused)).toMatchObject({ state: 'unresolved' })
  })

  it('refuses recovered duplicate starts, backwards turn ends, and missing live parent attribution', async () => {
    const h = harness()
    h.command.startTurn({ sessionId: root, startSeq: at(2), messageId: message('m'), operationId: h.prompt })
    h.command.endTurn(root, at(2), at(3))
    h.command.settle(h.prompt, 'done')
    await h.command.result
    const records = h.journal.records
    const duplicate = records.flatMap((record): ManagedCommandRecord[] => record.op === 'turn-started' ? [record, record] : [record])
    expect(recoverPriorCommand(duplicate)).toMatchObject({ state: 'unresolved' })
    const backwards = records.map((record): ManagedCommandRecord => record.op === 'turn-ended' ? { ...record, endSeq: at(1) } : record)
    expect(recoverPriorCommand(backwards)).toMatchObject({ state: 'unresolved' })
    const unrelated = records.map((record): ManagedCommandRecord => record.op === 'turn-started'
      ? { ...record, operationId: brandString<OperationId>('never-admitted') } : record)
    expect(recoverPriorCommand(unrelated)).toMatchObject({ state: 'unresolved' })
  })

  it('does not trust a cut that contradicts its ledger', async () => {
    const h = harness()
    h.stop()
    h.command.settle(h.prompt, 'stopped')
    await h.command.result
    const records = h.journal.records
    expect(recoverPriorCommand(records)).toMatchObject({ state: 'cut' })
    for (const dropped of ['opened', 'admitted', 'settled']) {
      expect(recoverPriorCommand(records.filter(record => record.op !== dropped))).toMatchObject({ state: 'unresolved' })
    }
    const lost = records.map((record): ManagedCommandRecord => record.op === 'settled' ? { ...record, result: 'lost' } : record)
    expect(recoverPriorCommand(lost)).toMatchObject({ state: 'unresolved' })
  })
})

describe('bounded encoded recovery', () => {
  const bytes = (record: ManagedCommandRecord, seq: number): Uint8Array => Buffer.from(envelope(record, seq))
  async function closed() {
    const h = harness()
    h.command.settle(h.prompt, 'done')
    await h.command.result
    return h.journal.records
  }

  it('uses the same reducer incrementally without treating an intermediate open as EOF', async () => {
    const records = await closed()
    const logical = createPriorCommandRecovery()
    const encoded = createEncodedPriorCommandRecovery()
    for (const [i, record] of records.entries()) {
      expect(logical.accept(record)).toEqual({ done: false })
      expect(encoded.acceptEntry(bytes(record, i))).toEqual({ done: false })
    }
    expect(logical.finish()).toEqual(recoverPriorCommand(records))
    expect(encoded.finish()).toEqual(recoverEncodedPriorCommand(records.map(bytes)))
    expect(() => logical.accept(records[0]!)).toThrow(expect.objectContaining({ code: 'MANAGED_COMMAND_RECOVERY_FINISHED' }))
    expect(() => encoded.acceptEntry(bytes(records[0]!, 0))).toThrow()
  })

  it('stops incremental consumption at unresolved evidence and does not inspect a later invalid tail', () => {
    const h = harness()
    const logical = createPriorCommandRecovery()
    const encoded = createEncodedPriorCommandRecovery()
    for (const [i, record] of h.journal.records.entries()) {
      logical.accept(record)
      encoded.acceptEntry(bytes(record, i))
    }
    const abandoned: ManagedCommandRecord = { ref: reference(), op: 'abandoned', byLaunchId: brandString<CommandLaunchId>('later') }
    expect(logical.accept(abandoned)).toEqual({ done: true })
    expect(encoded.acceptEntry(bytes(abandoned, h.journal.records.length))).toEqual({ done: true })
    expect(encoded.acceptEntry(new Uint8Array(LIMITS.encodedBytes + 1))).toEqual({ done: true })
    expect(encoded.finish()).toEqual(logical.finish())
  })

  it('accounts and recovers the same required bytes, including ordinary-event sequence gaps', async () => {
    const records = await closed()
    const lines = records.map((record, i) => bytes(record.op === 'cut' ? { ...record, throughSeq: at(i * 3 - 1) } : record, i * 3))
    expect(recoverEncodedPriorCommand(lines)).toMatchObject({ state: 'cut' })
    expect(recoverEncodedPriorCommand([])).toEqual({ state: 'none' })
  })

  it.each(['missing-lf', 'two-lines', 'invalid-utf8', 'unknown-field', 'ignorable', 'wrong-type', 'fraction-time', 'missing-open', 'nonincreasing-seq', 'wrong-cut-position'])('refuses %s encoded evidence', async (variant) => {
    const records = await closed()
    const lines = records.map(bytes)
    const first = JSON.parse(Buffer.from(lines[0]!).toString())
    if (variant === 'missing-lf') lines[0] = lines[0]!.slice(0, -1)
    if (variant === 'two-lines') lines[0] = Buffer.concat([lines[0]!, lines[0]!])
    if (variant === 'invalid-utf8') lines[0] = Buffer.from([0xff, 10])
    if (variant === 'unknown-field') lines[0] = Buffer.from(JSON.stringify({ ...first, extra: true }) + '\n')
    if (variant === 'ignorable') lines[0] = Buffer.from(JSON.stringify({ ...first, ignorable: true }) + '\n')
    if (variant === 'wrong-type') lines[0] = Buffer.from(JSON.stringify({ ...first, type: 'plugin:managed-command/record' }) + '\n')
    if (variant === 'fraction-time') lines[0] = Buffer.from(JSON.stringify({ ...first, time: 0.5 }) + '\n')
    if (variant === 'missing-open') lines.shift()
    if (variant === 'nonincreasing-seq') lines[1] = bytes(records[1]!, 0)
    if (variant === 'wrong-cut-position') lines[lines.length - 1] = bytes(records.at(-1)!, 100)
    expect(() => recoverEncodedPriorCommand(lines)).toThrow(ManagedCommandFormatError)
  })

  it('checks entry and aggregate full-envelope byte limits before accepting a cut', async () => {
    const records = await closed()
    expect(() => recoverEncodedPriorCommand([new Uint8Array(LIMITS.encodedBytes + 1)])).toThrow(ManagedCommandFormatError)
    const lines = records.map(bytes)
    // JSON whitespace is not record data but is still stored and must be counted.
    lines[0] = Buffer.concat([Buffer.alloc(LIMITS.encodedBytes - lines[0]!.byteLength, 32), lines[0]!])
    expect(() => recoverEncodedPriorCommand(lines)).toThrow(ManagedCommandFormatError)
  })

  it('does not read an unbounded tail after inconsistent or abandoned work', () => {
    const h = harness()
    let reads = 0
    function* entries() {
      for (const record of h.journal.records) { reads++; yield bytes(record, reads - 1) }
      reads++
      yield bytes({ ref: reference(), op: 'abandoned', byLaunchId: brandString<CommandLaunchId>('later') }, reads - 1)
      throw new Error('tail must not be requested')
    }
    expect(recoverEncodedPriorCommand(entries())).toEqual({ state: 'unresolved', ref: reference(), abandoned: true })
    expect(reads).toBe(3)
  })

  it('resets bounds only after a verified cut and preserves prior unresolved work', async () => {
    const records = await closed()
    const later = records.map((record): ManagedCommandRecord => {
      if (record.op === 'admitted' && record.cause.kind === 'prompt') return { ...record, ref: reference('2'), cause: { kind: 'prompt', requestId: reference('2').requestId } }
      return { ...record, ref: reference('2') }
    })
    const all = [...records, ...later].map((record, i) => bytes(record.op === 'cut' ? { ...record, throughSeq: at(i - 1) } : record, i))
    for (const index of [0, records.length]) all[index] = Buffer.concat([Buffer.alloc(3 * 1024 * 1024, 32), all[index]!])
    expect(recoverEncodedPriorCommand(all)).toMatchObject({ state: 'cut', ref: reference('2') })
    const incomplete = [...records.slice(0, 2), ...later].map(bytes)
    expect(recoverEncodedPriorCommand(incomplete)).toMatchObject({ state: 'unresolved', ref: reference() })
  })
})

describe('closed wire and storage values', () => {
  const ref = reference()

  it('accepts exact values', () => {
    expect(parseStopCommandRequest({ ref, stopId: 's', cause: 'user-cancel' })).toEqual({ ref, stopId: 's', cause: 'user-cancel' })
    expect(parsePermitAnswer({ ref, permitId: 'p', operationId: 'o', effect: 'model', allow: true })).toMatchObject({ allow: true })
    for (const subject of [
      { kind: 'activation', childId: 'child' },
      { kind: 'goal', goalId: 'goal', revision: 1 },
      { kind: 'delivery', sessionId: 'root', messageId: 'm', round: 2 },
    ]) expect(parseSubject(subject)).toEqual(subject)
  })

  it.each([
    { ref: { ...ref, version: 2 }, deadlineAt: 1, messageId: 'm' },
    { ref: { ...ref, extra: true }, deadlineAt: 1, messageId: 'm' },
    { ref, deadlineAt: 1, messageId: 'm', extra: true },
    { ref, deadlineAt: 1.5, messageId: 'm' },
    { ref, deadlineAt: 1, messageId: '' },
    { ref, deadlineAt: 1, messageId: 'x'.repeat(257) },
  ])('rejects open request %#', (value) => {
    expect(() => parseOpenCommandRequest(value)).toThrow(ManagedCommandFormatError)
  })

  it('rejects unknown record operations, fields, and answers', () => {
    expect(() => parseManagedCommandRecord({ ref, op: 'resumed' })).toThrow(ManagedCommandFormatError)
    expect(() => parseManagedCommandRecord({ ref, op: 'abandoned', byLaunchId: 'l', released: true })).toThrow(ManagedCommandFormatError)
    expect(() => parsePermitAnswer({ ref, permitId: 'p', operationId: 'o', effect: 'shell', allow: true })).toThrow(ManagedCommandFormatError)
    expect(() => parseStopCommandRequest({ ref, stopId: 's', cause: 'timeout' })).toThrow(ManagedCommandFormatError)
  })
})


describe('direct child participant recovery', () => {
  function chain(): (ManagedCommandRecord | ManagedCommandParticipant)[] {
    const h = harness()
    h.command.startTurn({ sessionId: root, startSeq: at(10), messageId: message('prompt'), operationId: h.prompt })
    const call = brandString<ToolCallId>('call')
    const activation = h.command.admit({ kind: 'tool', sessionId: root, turnStartSeq: at(10), callId: call, rootCallId: call },
      { kind: 'activation', childId: brandString<SessionId>('child') })
    if (!activation.admitted) throw new Error(activation.code)
    const identity = { version: 1, ref: h.command.ref, operationId: activation.operationId, runId: 'residency',
      rootSessionId: root, parentSessionId: root, childSessionId: 'child', initialMessageId: 'child-input', callId: call, rootCallId: call }
    const reserved = parseManagedCommandParticipant({ ...identity, phase: 'reserved' })
    const bound = parseManagedCommandParticipant({ ...identity, phase: 'bound', startSeq: 2 })
    const end = { ...identity, phase: 'child-ended', startSeq: 2, liveFromSeq: 2, throughSeq: 8, entrySha256: 'a'.repeat(64) }
    const returned = parseManagedCommandParticipant({ ...end, phase: 'returned', messageId: 'return', parentEventSeq: 20, parentEntrySha256: 'b'.repeat(64) })
    return [...h.journal.records, reserved, bound, parseManagedCommandParticipant(end), returned,
      { ref: h.command.ref, op: 'settled', operationId: activation.operationId, result: 'done' },
      { ref: h.command.ref, op: 'turn-ended', sessionId: root, startSeq: at(10), endSeq: at(30) },
      { ref: h.command.ref, op: 'settled', operationId: h.prompt, result: 'done' },
      { ref: h.command.ref, op: 'cut', kind: 'quiescent', certifies: 'tracked-operations', throughSeq: at(10), operations: 2,
        turns: [{ sessionId: root, startSeq: at(10), endSeq: at(30), operationId: h.prompt, messageId: message('prompt') }] }]
  }
  const wire = (rows: (ManagedCommandRecord | ManagedCommandParticipant)[]) => rows.map((data, seq) => Buffer.from(JSON.stringify({
    type: 'phase' in data ? 'managed-command/participant' : 'managed-command/record', seq, time: 1,
    data: 'op' in data && data.op === 'cut' ? { ...data, throughSeq: seq - 1 } : data,
  }) + '\n'))
  it('uses the same reducer and requires settlement after the returned phase', () => {
    const rows = chain()
    expect(recoverPriorCommand(rows)).toMatchObject({ state: 'cut' })
    expect(recoverEncodedPriorCommand(wire(rows))).toMatchObject({ state: 'cut' })
    for (let i = 4; i <= 8; i++) expect(recoverEncodedPriorCommand(wire(rows.slice(0, i)))).toMatchObject({ state: 'unresolved' })
  })
  it.each(['call', 'owner', 'run', 'child', 'range', 'digest', 'phase', 'settled-early'] as const)('refuses %s evidence rather than releasing the root', (mutation) => {
    const rows = chain()
    if (mutation === 'call') rows[4] = { ...rows[4], callId: 'other' } as ManagedCommandParticipant
    if (mutation === 'owner') rows[4] = { ...rows[4], parentSessionId: 'other' } as ManagedCommandParticipant
    if (mutation === 'run') rows[5] = { ...rows[5], runId: 'other' } as ManagedCommandParticipant
    if (mutation === 'child') rows[5] = { ...rows[5], childSessionId: 'other' } as ManagedCommandParticipant
    if (mutation === 'range') rows[6] = { ...rows[6], liveFromSeq: 3 } as ManagedCommandParticipant
    if (mutation === 'digest') rows[7] = { ...rows[7], entrySha256: 'c'.repeat(64) } as ManagedCommandParticipant
    if (mutation === 'phase') rows.splice(6, 1)
    if (mutation === 'settled-early') rows.splice(5, 0, rows[8]!)
    expect(recoverPriorCommand(rows)).toMatchObject({ state: 'unresolved' })
    expect(recoverEncodedPriorCommand(wire(rows))).toMatchObject({ state: 'unresolved' })
  })
  it.each([{ version: 2 }, { extra: true }, { phase: 'unknown' }, { operationId: '' }])('refuses nonclosed participant DTO %j', (delta) => {
    expect(() => parseManagedCommandParticipant({ ...chain()[4], ...delta })).toThrow()
  })
  function continuedChain(): (ManagedCommandRecord | ManagedCommandParticipant)[] {
    const rows = chain(), first = rows[7]!
    if (!('phase' in first) || first.phase !== 'returned') throw new Error('Missing first return')
    const previous = { operationId: first.operationId, runId: first.runId, initialMessageId: first.initialMessageId,
      startSeq: first.startSeq, liveFromSeq: first.liveFromSeq, throughSeq: first.throughSeq, entrySha256: first.entrySha256,
      messageId: first.messageId, parentEventSeq: first.parentEventSeq, parentEntrySha256: first.parentEntrySha256, prefixSha256: 'c'.repeat(64) }
    const identity = { version: 2, previous, ref: first.ref, operationId: 'follow-up', runId: 'second-residency',
      rootSessionId: root, parentSessionId: root, childSessionId: 'child', initialMessageId: 'second-input', callId: 'follow-call', rootCallId: 'follow-call' }
    const phases = [
      { ...identity, phase: 'reserved' }, { ...identity, phase: 'bound', startSeq: 10 },
      { ...identity, phase: 'child-ended', startSeq: 10, liveFromSeq: 10, throughSeq: 18, entrySha256: 'd'.repeat(64) },
      { ...identity, phase: 'returned', startSeq: 10, liveFromSeq: 10, throughSeq: 18, entrySha256: 'd'.repeat(64), messageId: 'second-return', parentEventSeq: 28, parentEntrySha256: 'e'.repeat(64) },
    ].map(parseManagedCommandParticipant)
    rows.splice(9, 0, parseManagedCommandRecord({ ref: first.ref, op: 'admitted', operationId: 'follow-up',
      cause: { kind: 'tool', sessionId: root, turnStartSeq: 10, callId: 'follow-call', rootCallId: 'follow-call' },
      subject: { kind: 'activation', childId: 'child' } }), ...phases,
    parseManagedCommandRecord({ ref: first.ref, op: 'settled', operationId: 'follow-up', result: 'done' }))
    const cut = rows.at(-1)!
    if (!('op' in cut) || cut.op !== 'cut') throw new Error('Missing cut')
    rows[rows.length - 1] = { ...cut, operations: 3 }
    return rows
  }
  it('requires both returned residencies and both settlements before recovering a two-residency cut', () => {
    const rows = continuedChain()
    expect(recoverPriorCommand(rows)).toMatchObject({ state: 'cut' })
    expect(recoverEncodedPriorCommand(wire(rows))).toMatchObject({ state: 'cut' })
    for (let end = 10; end < rows.length; end++) expect(recoverEncodedPriorCommand(wire(rows.slice(0, end)))).toMatchObject({ state: 'unresolved' })
  })
  it.each(['predecessor-run', 'predecessor-end', 'predecessor-return', 'predecessor-input', 'prefix-change', 'range-gap', 'reused-run', 'reused-input', 'unsettled-first', 'late-first-settlement'] as const)(
    'refuses malformed two-residency evidence: %s', (mutation) => {
      const rows = continuedChain(), reserved = rows[10]!, bound = rows[11]!
      if (!('phase' in reserved) || reserved.version !== 2 || !('phase' in bound) || bound.version !== 2) throw new Error('Missing continuation')
      if (mutation === 'unsettled-first') rows.splice(8, 1)
      else if (mutation === 'late-first-settlement') { const [settled] = rows.splice(8, 1); rows.splice(13, 0, settled!) }
      else if (mutation === 'prefix-change') rows[11] = { ...bound, previous: { ...bound.previous, prefixSha256: 'f'.repeat(64) } }
      else if (mutation === 'range-gap') rows[11] = parseManagedCommandParticipant({ ...bound, startSeq: 11 })
      else {
        const delta = mutation === 'predecessor-run' ? { previous: { ...reserved.previous, runId: 'wrong' } }
          : mutation === 'predecessor-end' ? { previous: { ...reserved.previous, entrySha256: 'f'.repeat(64) } }
            : mutation === 'predecessor-return' ? { previous: { ...reserved.previous, parentEntrySha256: 'f'.repeat(64) } }
              : mutation === 'predecessor-input' ? { previous: { ...reserved.previous, initialMessageId: 'wrong' } }
                : mutation === 'reused-run' ? { runId: reserved.previous.runId } : { initialMessageId: reserved.previous.initialMessageId }
        rows[10] = parseManagedCommandParticipant({ ...reserved, ...delta })
      }
      expect(recoverPriorCommand(rows)).toMatchObject({ state: 'unresolved' })
      expect(recoverEncodedPriorCommand(wire(rows))).toMatchObject({ state: 'unresolved' })
    })
  it('accounts participant envelope bytes in the same predecode aggregate ceiling', () => {
    const rows = wire(chain())
    rows[4] = Buffer.concat([Buffer.from(' '.repeat(3 * 1024 * 1024)), rows[4]!])
    rows[5] = Buffer.concat([Buffer.from(' '.repeat(2 * 1024 * 1024)), rows[5]!])
    expect(() => recoverEncodedPriorCommand(rows)).toThrow()
  })
})
