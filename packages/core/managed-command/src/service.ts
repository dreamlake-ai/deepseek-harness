/**
 * Foreground-only composition of the root ledger with an exact live Agent.
 * The host must mount and restore the real owning writer before attaching.
 * Root jobs join their real producers and pumps; background notices, goals
 * and child producers require their own admission integration.
 * @module
 */
import { symbols, type Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { HarnessError } from '@deepseek-ai/dsh-error'
import { freezeMessage } from '@deepseek-ai/dsh-llm'
import type { DispatchGuard } from '@deepseek-ai/dsh-llm'
import type { JobAdmission, JobExecution, JobOutcome } from '@deepseek-ai/dsh-jobs'
import type { MessageId } from '@deepseek-ai/dsh-llm'
import type { SessionEvent, SessionSeq, UserMessage } from '@deepseek-ai/dsh-session'
import '@deepseek-ai/dsh-tools'
import { ManagedCommandRoot, parseOpenCommandRequest, parseStopCommandRequest } from './index.ts'
import type { ManagedCommand } from './index.ts'
import { createSessionCommandJournal } from './journal.ts'
import type { ManagedAgentHandle, ManagedAgentOptions, CommandResult, PermitEffect, OpenRefusal, OperationId } from './types.ts'

// Ownership lives on the exact Agent, not in a process-global registry/cache.
const attachment = Symbol('managed foreground attachment')
type OwnedAgent = Agent & { [attachment]?: object }
type Fact =
  | { kind: 'start'; seq: SessionSeq; turn: number }
  | { kind: 'claim'; turn: number }
  | { kind: 'tool-start'; seq: SessionSeq; turn: number; callId: string }
  | { kind: 'reserved'; turn: number; callId: string; callSeq: SessionSeq; messageId: MessageId }
  | { kind: 'tool-end'; turn: number; callId: string; messageId: MessageId }
  | { kind: 'end'; seq: SessionSeq; turn: number; outcome: 'done' | 'failed' | 'stopped' }

interface OwnedJob {
  readonly operation: OperationId
  readonly call: { seq: SessionSeq; open: boolean; reservedId?: MessageId; messageId?: MessageId }
  readonly delivery: OperationId
  readonly joined: Promise<void>
  execution?: JobExecution
  outcome?: JobOutcome
  notStarted?: boolean
  cancelled?: boolean
}

/** A foreground attachment cannot prove its current identity or accounting. */
export class ManagedAgentError extends HarnessError {
  constructor() { super('Managed foreground Agent is unavailable or unresolved', 'MANAGED_AGENT_UNAVAILABLE') }
}

/**
 * Attach one foreground-only ledger to a normally restored, idle root Agent.
 * This is an in-process trusted-host port, not general producer readiness or a
 * public authorization API. Unattributed input poisons ownership permanently.
 * @param ctx - host with exact Agent, Session and owning persistence registries.
 * @param agent - exact registered Agent with an empty inbox and no background producers.
 * @param options - injected clock/permit authority and synchronous current-host fence.
 * @returns an owned handle after stable recovery and true-idle maintenance retire.
 * @throws if recovery, current ownership or true idle cannot be established.
 */
export async function attachManagedAgentRoot(
  ctx: Context, agent: Agent, options: ManagedAgentOptions,
): Promise<ManagedAgentHandle> {
  const session = agent.session
  const jobs = ctx.get('jobs')
  const jobsIdentity = jobs && Reflect.get(jobs, symbols.original)
  const owned = agent as OwnedAgent
  const token = {}
  const lifecycle = new AbortController()
  const listeners: (() => void)[] = []
  let recoveredReady = false
  let checkWriter = () => {}
  let lastManaged: SessionEvent | undefined
  let disposed = false
  let disposing = false
  let opening: Promise<void> | undefined
  let poison = false
  let active: {
    command: ManagedCommand
    abort: AbortController
    message: UserMessage
    messageBytes: string
    inserted: boolean
    claimed: boolean
    started: boolean
    ended: boolean
    turn?: { number: number; seq: SessionSeq }
    calls: Map<string, { seq: SessionSeq; open: boolean; reservedId?: MessageId; messageId?: MessageId }>
    jobs: Set<OwnedJob>
    callCount: number
    outcome: 'done' | 'failed' | 'stopped'
    completion?: Promise<CommandResult>
    cancel?: Promise<void>
  } | undefined
  const queue: Fact[] = []
  let queueBytes = 0
  let draining = false
  const guards = new Set<object>()
  let notifyGuards: (() => void) | undefined

  function current() {
    const currentJobs = ctx.get('jobs')
    if (disposed || options.signal?.aborted || owned[attachment] !== token
      || ctx.get('agents')?.get(agent.id) !== agent || agent.session !== session
      || ctx.get('sessions')?.get(session.id) !== session || (currentJobs && Reflect.get(currentJobs, symbols.original)) !== jobsIdentity
      || ctx.get('sessionPersistence')?.durableLog(session) === undefined) throw new ManagedAgentError()
    checkWriter()
    options.assertCurrent()
  }
  function emptyInbox() {
    if (agent.inbox.nextTurn.length || agent.inbox.nextStep.length) throw new ManagedAgentError()
  }
  function cancelOwned() {
    const run = active
    if (!run || run.cancel) return
    // Never append inbox/cancellation records inside Session publication.
    run.cancel = Promise.resolve().then(() => {
      for (const job of run.jobs) cancelJob(job)
      agent.cancel({ kind: 'hook', reason: 'managed command stopped' })
    })
      .catch(() => { poison = true })
  }
  function cancelJob(job: OwnedJob) {
    if (!job.execution || job.cancelled) return
    job.cancelled = true
    try { job.execution.cancel('managed command stopped') } catch { poison = true }
  }
  function fail() {
    poison = true
    active?.abort.abort(new ManagedAgentError())
    cancelOwned()
  }
  function capture(fact: Fact) {
    if (!active || active.ended) { fail(); return }
    const bytes = Buffer.byteLength(JSON.stringify(fact))
    if (queue.length >= 8192 || queueBytes + bytes > 4 * 1024 * 1024) { fail(); return }
    queue.push(Object.freeze(fact)); queueBytes += bytes
  }
  function drain() {
    if (draining) throw new ManagedAgentError()
    draining = true
    try {
      const run = active
      if (!run) { if (queue.length) throw new ManagedAgentError(); return }
      while (queue.length) {
        const fact = queue.shift()
        if (!fact) throw new ManagedAgentError()
        queueBytes -= Buffer.byteLength(JSON.stringify(fact))
        if (fact.kind === 'start') {
          if (run.started || run.turn) throw new ManagedAgentError()
          run.turn = { number: fact.turn, seq: fact.seq }; run.started = true
        } else if (fact.kind === 'claim') {
          if (!run.turn || run.turn.number !== fact.turn || run.claimed) throw new ManagedAgentError()
          const admitted = run.command.startTurn({ sessionId: session.id, startSeq: run.turn.seq,
            messageId: run.message.id, operationId: run.command.promptOperationId })
          if (!admitted.admitted) throw new ManagedAgentError()
          run.claimed = true
        } else if (fact.kind === 'tool-start') {
          if (!run.turn || run.turn.number !== fact.turn || !run.claimed || run.ended
            || run.calls.get(fact.callId)?.open || run.callCount >= 2048) throw new ManagedAgentError()
          run.calls.set(fact.callId, { seq: fact.seq, open: true }); run.callCount++
        } else if (fact.kind === 'reserved') {
          const call = run.calls.get(fact.callId)
          if (!run.turn || run.turn.number !== fact.turn || !call?.open
            || call.seq !== fact.callSeq || call.reservedId) throw new ManagedAgentError()
          call.reservedId = fact.messageId
        } else if (fact.kind === 'tool-end') {
          const call = run.calls.get(fact.callId)
          if (!run.turn || run.turn.number !== fact.turn || !call?.open
            || call.reservedId !== fact.messageId) throw new ManagedAgentError()
          call.open = false; call.messageId = fact.messageId
        } else {
          if (!run.turn || run.turn.number !== fact.turn || !run.claimed || run.ended
            || !run.command.endTurn(session.id, run.turn.seq, fact.seq)) throw new ManagedAgentError()
          run.ended = true; run.outcome = fact.outcome
        }
      }
    } finally { draining = false }
  }
  function admissible() {
    current()
    const run = active
    if (poison || disposing || !run || run.abort.signal.aborted || !run.claimed || !run.turn || run.ended
      || queue.length || run.command.phase !== 'open') throw new ManagedAgentError()
    return run
  }

  const onAbort = () => {
    if (!recoveredReady) lifecycle.abort(options.signal?.reason)
    else fail()
  }
  if (owned[attachment] !== undefined) throw new ManagedAgentError()
  owned[attachment] = token
  options.signal?.addEventListener('abort', onAbort, { once: true })
  try {
    return await agent.runMaintenance(async (signal) => {
      signal.throwIfAborted(); current(); emptyInbox()
      const recovered = await createSessionCommandJournal(session, ctx.sessionPersistence, { signal: lifecycle.signal })
      signal.throwIfAborted(); current(); emptyInbox()
      if (recovered.status !== 'ready') throw new ManagedAgentError()
      recoveredReady = true
      const rawJournal = recovered.journal
      const journal = {
        ...rawJournal,
        async flush() {
          const acknowledged = await rawJournal.flush()
          current()
          if (poison) throw new ManagedAgentError()
          return acknowledged
        },
      }
      const writer = ctx.sessionPersistence.durableLog(session)
      if (!writer) throw new ManagedAgentError()
      checkWriter = () => { if (lastManaged) writer.encodedEntry(lastManaged) }
      const root = new ManagedCommandRoot(session.id, { clock: options.clock, authority: options.authority, journal }, recovered.prior)

      async function admit(effect: PermitEffect, install: (guard: DispatchGuard) => void, exact: () => void) {
        try {
          exact(); drain()
          const run = admissible(), turn = run.turn
          if (!await journal.flush()) throw new ManagedAgentError()
          exact(); if (admissible() !== run || run.turn !== turn) throw new ManagedAgentError()
          const permit = await run.command.requestPermit(run.command.promptOperationId, effect)
          exact(); if (!permit.granted || admissible() !== run || run.turn !== turn) throw new ManagedAgentError()
          const guardToken = {}; guards.add(guardToken)
          try {
            install({
              signal: run.abort.signal,
              run<T>(start: () => T): T {
                if (!guards.has(guardToken)) throw new ManagedAgentError()
                exact(); if (admissible() !== run || run.turn !== turn) throw new ManagedAgentError()
                const outcome = run.command.dispatch(permit.permit, start)
                if (!outcome.dispatched) throw new ManagedAgentError()
                return outcome.value
              },
              dispose() { guards.delete(guardToken); notifyGuards?.() },
            })
          } catch (error) { guards.delete(guardToken); notifyGuards?.(); throw error }
        } catch (error) { fail(); throw error }
      }
      const jobAdmission: JobAdmission = {
        async admit(request) {
          let ownedJob: OwnedJob | undefined
          let done: ReturnType<typeof Promise.withResolvers<void>> | undefined
          try {
            drain()
            const run = admissible(), turn = run.turn, identity = request.toolCall
            const call = identity && run.calls.get(identity.rootCallId)
            const exact = () => {
              request.signal?.throwIfAborted()
              if (request.owner !== agent || ctx.agents.currentInitiator() !== agent || !identity || !call?.open
                || active !== run || run.turn !== turn || run.calls.get(identity.rootCallId) !== call) throw new ManagedAgentError()
            }
            exact()
            if (!identity || !turn || !call?.reservedId) throw new ManagedAgentError()
            const admitted = run.command.admit({ kind: 'tool', sessionId: session.id, turnStartSeq: turn.seq,
              callId: identity.callId, rootCallId: identity.rootCallId }, { kind: 'job', sessionId: session.id, jobId: request.id })
            if (!admitted.admitted) throw new ManagedAgentError()
            const delivery = run.command.admit({ kind: 'operation', operationId: admitted.operationId },
              { kind: 'delivery', sessionId: session.id, messageId: call.reservedId })
            if (!delivery.admitted) throw new ManagedAgentError()
            done = Promise.withResolvers<void>()
            const work: OwnedJob = { operation: admitted.operationId, delivery: delivery.operationId, call, joined: done.promise }
            ownedJob = work; run.jobs.add(work)
            if (!await journal.flush()) throw new ManagedAgentError()
            exact(); if (admissible() !== run) throw new ManagedAgentError()
            const permission = await run.command.requestPermit(work.operation, 'job')
            exact(); if (!permission.granted || admissible() !== run) throw new ManagedAgentError()
            let completed = false
            const joined = done
            return {
              run(start) {
                exact(); if (admissible() !== run) throw new ManagedAgentError()
                const result = run.command.dispatch(permission.permit, start)
                if (!result.dispatched) throw new ManagedAgentError()
                return result.value
              },
              complete(outcome) {
                if (completed) { fail(); return }
                completed = true
                if (outcome.state === 'not-started') {
                  work.notStarted = true; joined.resolve(); return
                }
                if (outcome.execution) work.execution = outcome.execution
                if (outcome.state === 'unknown') fail()
                if (!work.execution) { joined.resolve(); fail(); return }
                if (run.abort.signal.aborted || poison) cancelJob(work)
                void work.execution.joined.then((result) => { work.outcome = result }, () => { fail() }).finally(joined.resolve)
              },
            }
          } catch (error) {
            if (ownedJob) ownedJob.notStarted = true
            done?.resolve(); fail(); throw error
          }
        },
      }
      if (jobs) listeners.push(jobs.attachAdmission(agent, jobAdmission))
      listeners.push(ctx.on('tools/result-reserved', (reservation) => {
        if (reservation.agent !== agent || reservation.session !== session) return
        try { capture({ kind: 'reserved', turn: reservation.turn, callId: reservation.callId,
          callSeq: reservation.callSeq, messageId: reservation.messageId }) } catch { fail() }
      }))
      listeners.push(ctx.on('session/event', (subject, event) => {
        if (subject !== session) return
        if (event.type === 'managed-command/record') lastManaged = event
        try {
          if (event.type === 'tool/call') capture({ kind: 'tool-start', seq: event.seq, turn: event.data.turn, callId: event.data.callId })
          else if (event.type === 'tool/result') capture({ kind: 'tool-end', turn: event.data.turn, callId: event.data.message.toolCallId, messageId: event.data.message.id })
          else if (event.type === 'turn/start') capture({ kind: 'start', seq: event.seq, turn: event.data.turn })
          else if (event.type === 'turn/end') capture({ kind: 'end', seq: event.seq, turn: event.data.turn,
            outcome: event.data.reason.kind === 'completed' ? 'done' : event.data.reason.kind === 'aborted' ? 'stopped' : 'failed' })
        } catch { fail() }
      }))
      listeners.push(ctx.on('agent/inbox/inserted', ({ agent: subject, message }) => {
        if (subject !== agent) return
        try {
          const run = active
          if (!run || run.inserted || message.id !== run.message.id || JSON.stringify(message) !== run.messageBytes) { fail(); return }
          run.inserted = true
        } catch { fail() }
      }))
      listeners.push(ctx.on('agent/inbox/claimed', ({ agent: subject, message, turn }) => {
        if (subject !== agent) return
        try {
          const run = active
          if (!run || !run.inserted || message.id !== run.message.id || JSON.stringify(message) !== run.messageBytes) { fail(); return }
          capture({ kind: 'claim', turn })
        } catch { fail() }
      }))
      listeners.push(ctx.on('llm/dispatch-admission', async (_request, install) => {
        const initiator = ctx.agents.currentInitiator()
        if (initiator !== undefined && initiator !== agent) return
        await admit('model', install, () => { if (ctx.agents.currentInitiator() !== agent) throw new ManagedAgentError() })
      }))
      listeners.push(ctx.on('tools/dispatch-admission', async (exec, install) => {
        if (exec.agent !== undefined && exec.agent !== agent) return
        const callId = exec.callId, rootCallId = exec.rootCallId, execution = exec
        try { drain() } catch (error) { fail(); throw error }
        const rootCall = active?.calls.get(rootCallId)
        await admit('tool', install, () => {
          if (execution.agent !== agent || ctx.agents.currentInitiator() !== agent
            || execution.callId !== callId || execution.rootCallId !== rootCallId
            || !rootCall?.open || !rootCall.reservedId || active?.calls.get(rootCallId) !== rootCall) throw new ManagedAgentError()
        })
      }))

      async function finish(run: NonNullable<typeof active>): Promise<CommandResult> {
        try {
          await agent.whenIdle()
          await run.cancel
          await Promise.all([...run.jobs].map(job => job.joined))
          while (guards.size) await new Promise<void>((resolve) => { notifyGuards = resolve })
          notifyGuards = undefined
          current(); emptyInbox(); drain()
          if (poison || !run.inserted || !run.claimed || !run.ended || active !== run
            || [...run.calls.values()].some(call => call.open)) throw new ManagedAgentError()
          // A publication callback is not a durable receipt. ACK the exact owning
          // Session after driver/raw joins before settling pre-admitted delivery.
          if (run.jobs.size) {
            if (!await journal.flush()) throw new ManagedAgentError()
            current(); emptyInbox(); drain()
            if (poison || active !== run) throw new ManagedAgentError()
          }
          for (const job of run.jobs) {
            if (job.notStarted) {
              if (!run.command.settle(job.operation, 'not-started') || !run.command.settle(job.delivery, 'not-started')) throw new ManagedAgentError()
              continue
            }
            if (!job.outcome || job.call.open || !job.call.messageId
              || job.call.messageId !== job.call.reservedId) throw new ManagedAgentError()
            let result: 'done' | 'failed' | 'stopped' = 'failed'
            if (job.outcome.status === 'completed') result = 'done'
            else if (job.outcome.status === 'killed') result = 'stopped'
            if (!run.command.settle(job.operation, result) || !run.command.settle(job.delivery, 'done')) throw new ManagedAgentError()
          }
          // No await between the final joined state check and selecting the cut.
          run.command.settle(run.command.promptOperationId, run.outcome)
        } catch {
          fail()
          await run.cancel
          await Promise.all([...run.jobs].map(job => job.joined))
          // Failure does not release attachment or skip the real driver join.
          await agent.whenIdle()
          while (guards.size) await new Promise<void>((resolve) => { notifyGuards = resolve })
          notifyGuards = undefined
          run.command.settle(run.command.promptOperationId, 'lost')
          run.command.concludeStop()
        }
        return run.command.result
      }
      let disposal: Promise<void> | undefined
      const handle: ManagedAgentHandle = {
        async open(input, inputMessage) {
          if (opening || disposing || disposed) throw new ManagedAgentError()
          const pending = Promise.withResolvers<void>()
          opening = pending.promise
          try {
            const request = parseOpenCommandRequest(input)
            const message = freezeMessage(inputMessage)
            if (message.id !== request.messageId) throw new ManagedAgentError()
            const messageBytes = JSON.stringify(message)
            if (Buffer.byteLength(messageBytes) > 4 * 1024 * 1024) throw new ManagedAgentError()
            let run: NonNullable<typeof active> | undefined
            const opened = await agent.runMaintenance<{ opened: true } | { opened: false; code: OpenRefusal }>((maintenanceSignal) => {
              maintenanceSignal.throwIfAborted(); current(); emptyInbox()
              if (poison || disposing || guards.size || queue.length) throw new ManagedAgentError()
              const abort = new AbortController()
              const result = root.open(request, abort)
              if (!result.opened) return Promise.resolve(result)
              run = { command: result.command, abort, message, messageBytes, inserted: false, claimed: false,
                started: false, ended: false, calls: new Map(), jobs: new Set(), callCount: 0, outcome: 'failed' }
              active = run
              abort.signal.addEventListener('abort', cancelOwned, { once: true })
              try { agent.followup(message) } catch { fail() }
              return Promise.resolve({ opened: true as const })
            })
            if (!opened.opened) return opened
            if (!run) throw new ManagedAgentError()
            // Maintenance must retire before joining the driver it released.
            run.completion = finish(run)
            return { opened: true, command: { ref: run.command.ref, result: run.completion } }
          } finally { opening = undefined; pending.resolve() }
        },
        answerPermit(answer) { current(); return root.current?.answerPermit(answer) ?? false },
        async stop(input) {
          const request = parseStopCommandRequest(input)
          current()
          const run = active
          if (!run) return { state: 'wrong-command' }
          const state = run.command.stop(request)
          if (state === 'wrong-command') return { state }
          cancelOwned()
          // If open is still leaving maintenance, its finish owner is attached next.
          await opening
          await agent.whenIdle()
          if (run.completion) return { state, result: await run.completion }
          return { state }
        },
        observe() {
          current()
          return { poisoned: poison, disposed, ...root.current ? { phase: root.current.phase, ref: root.current.ref } : {} }
        },
        dispose() {
          if (disposal) return disposal
          disposing = true
          disposal = (async () => {
            await opening
            const run = active
            if (run && run.command.phase !== 'cut') { fail(); await run.cancel }
            if (run?.completion) await run.completion
            await agent.whenIdle()
            for (const off of listeners.splice(0)) off()
            options.signal?.removeEventListener('abort', onAbort)
            lifecycle.abort(); disposed = true
            if (owned[attachment] === token) Reflect.deleteProperty(owned, attachment)
          })()
          return disposal
        },
      }
      signal.throwIfAborted(); current()
      return handle
    })
  } catch (error) {
    options.signal?.removeEventListener('abort', onAbort)
    for (const off of listeners.splice(0)) off()
    lifecycle.abort()
    if (owned[attachment] === token) Reflect.deleteProperty(owned, attachment)
    throw error
  }
}
