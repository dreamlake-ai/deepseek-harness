/**
 * Composition of the root ledger with an exact live Agent and admitted jobs.
 * The host must mount and restore the real owning writer before attaching.
 * Root jobs join their real producers, pumps and preissued completion inputs;
 * goals and child producers require their own admission integration.
 * @module
 */
import { createAgentScope, type AgentScope, type Fact, type Input, type Call, type Turn } from './agent-scope.ts'
import type { SubagentAdmission, SubagentAdmissionRegistration, SubagentAdmissionRequest, SubagentChildBinding, SubagentCompletionReceipt } from '@deepseek-ai/dsh-subagent'
import { symbols, type Context } from '@deepseek-ai/cordis'
import type { GoalAdmission, GoalAdmissionRegistration, GoalMutationRequest, GoalMutationReceipt, GoalDeliveryRequest, GoalDeliveryReceipt } from '@deepseek-ai/dsh-goal'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { HarnessError } from '@deepseek-ai/dsh-error'
import { freezeMessage } from '@deepseek-ai/dsh-llm'
import type { DispatchGuard } from '@deepseek-ai/dsh-llm'
import type { CompletionReceipt, CompletionTicket, JobCompletionRequest, JobAdmissionRequest, JobAdmission, JobExecution, JobOutcome } from '@deepseek-ai/dsh-jobs'
import type { MessageId } from '@deepseek-ai/dsh-llm'
import type { SessionEvent, UserMessage } from '@deepseek-ai/dsh-session'
import '@deepseek-ai/dsh-tools'
import { ManagedCommandRoot, parseOpenCommandRequest, parseStopCommandRequest } from './index.ts'
import type { ManagedCommand } from './index.ts'
import { createSessionCommandJournal } from './journal.ts'
import type { ManagedAgentHandle, ManagedAgentOptions, CommandResult, PermitEffect, OpenRefusal, OperationId } from './types.ts'

// Ownership lives on the exact Agent, not in a process-global registry/cache.
const attachment = Symbol('managed root attachment')
type OwnedAgent = Agent & { [attachment]?: object }
interface OwnedGoal {
  readonly operation: OperationId
  readonly id: string
  readonly revision: number
}
interface OwnedGoalDelivery {
  readonly request: GoalDeliveryRequest
  readonly input: Input
  readonly promise: Promise<GoalDeliveryReceipt>
  entered: boolean
}
interface OwnedJob {
  readonly operation: OperationId
  readonly call: Call
  readonly delivery: OperationId
  readonly joined: Promise<void>
  readonly request: JobAdmissionRequest
  readonly notice: Input
  readonly decision: ReturnType<typeof Promise.withResolvers<CompletionReceipt>>
  receipt?: CompletionReceipt
  refusal?: CompletionReceipt
  publishing?: Promise<CompletionReceipt>
  publishBytes?: string
  entered?: boolean
  collector?: Call
  collection?: Promise<CompletionReceipt>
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
 * Attach one root ledger to a normally restored, idle root Agent.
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
  const rootAgent = agent
  const childRuntime = options.children?.runtime
  const childRuntimeIdentity: unknown = childRuntime && Reflect.get(childRuntime, symbols.original)
  let childRegistration: SubagentAdmissionRegistration | undefined
  const goals = ctx.get('goals')
  const goalsIdentity: unknown = goals && Reflect.get(goals, symbols.original)
  let goalRegistration: GoalAdmissionRegistration | undefined
  let expectedGoalChange: GoalMutationRequest | undefined
  const jobs = ctx.get('jobs')
  const jobsIdentity: unknown = jobs && Reflect.get(jobs, symbols.original)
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
    agent: Agent
    children: Map<Agent, {
      binding: SubagentChildBinding
      scope: AgentScope
      completion: Promise<SubagentCompletionReceipt>
      release: () => void
      assertCurrent: () => void
      input: Input | undefined
    }>
    childAdmission?: SubagentAdmission
    command: ManagedCommand
    deadlineAt: number
    deadlineMono: number
    abort: AbortController
    message: UserMessage
    messageBytes: string
    inserted: boolean
    claimed: boolean
    started: boolean
    ended: boolean
    turn?: Turn
    turns: Map<number, Turn>
    inputs: Map<MessageId, Input>
    inputBytes: number
    contextCount: number
    calls: Map<string, Call>
    jobs: Set<OwnedJob>
    goals: OwnedGoal[]
    goalMutations: GoalMutationReceipt[]
    goalDeliveries: Map<MessageId, OwnedGoalDelivery>
    callCount: number
    outcome: 'done' | 'failed' | 'stopped'
    completion?: Promise<CommandResult>
    cancel?: Promise<void>
  } | undefined
  const queue: { fact: Fact; scope: AgentScope }[] = []
  let queueBytes = 0
  let draining = false
  const progress = new Set<() => void>()
  function changed() { for (const resolve of [...progress]) resolve(); progress.clear() }
  function nextChange() { return new Promise<void>(resolve => progress.add(resolve)) }
  const guards = new Map<object, AgentScope>()
  let notifyGuards: (() => void) | undefined

  function current() {
    if (childRuntime && Reflect.get(ctx.get('subagents') ?? {}, symbols.original) !== childRuntimeIdentity) throw new ManagedAgentError()
    const currentJobs = ctx.get('jobs')
    if (disposed || options.signal?.aborted || owned[attachment] !== token
      || ctx.get('agents')?.get(agent.id) !== agent || agent.session !== session
      || ctx.get('sessions')?.get(session.id) !== session || (currentJobs && Reflect.get(currentJobs, symbols.original)) !== jobsIdentity
      || ctx.get('sessionPersistence')?.durableLog(session) === undefined) throw new ManagedAgentError()
    const currentGoals = ctx.get('goals')
    if ((currentGoals && Reflect.get(currentGoals, symbols.original)) !== goalsIdentity) throw new ManagedAgentError()
    goalRegistration?.assertCurrent()
    checkWriter()
    options.assertCurrent()
  }
  function emptyInbox() {
    if (agent.inbox.nextTurn.length || agent.inbox.nextStep.length) throw new ManagedAgentError()
  }
  function cancelOwned() {
    const run = active
    if (!run || run.cancel) return
    try { goalRegistration?.driver.close() } catch { poison = true }
    // Never append inbox/cancellation records inside Session publication.
    run.cancel = Promise.resolve().then(() => {
      childRegistration?.close()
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
    for (const work of active?.jobs ?? []) {
      if (!work.receipt) work.receipt = Object.freeze({ state: 'unresolved', id: work.request.id, completionMessageId: work.notice.messageId })
      work.decision.resolve(work.receipt)
    }
    cancelOwned(); changed()
  }
  function capture(fact: Fact, scope: AgentScope | undefined = active) {
    if (!active || !scope) { fail(); return }
    const bytes = Buffer.byteLength(JSON.stringify(fact))
    if (queue.length >= 8192 || queueBytes + bytes > 4 * 1024 * 1024) { fail(); return }
    queue.push({ fact: Object.freeze(fact), scope }); queueBytes += bytes; changed()
  }
  function drain() {
    if (draining) throw new ManagedAgentError()
    draining = true
    try {
      const run = active
      if (!run) { if (queue.length) throw new ManagedAgentError(); return }
      while (queue.length) {
        const entry = queue.shift()
        if (!entry) throw new ManagedAgentError()
        const { fact, scope } = entry
        queueBytes -= Buffer.byteLength(JSON.stringify(fact))
        if (fact.kind === 'start') {
          if (scope.turns.has(fact.turn) || (scope.turn && !scope.turn.ended) || scope.turns.size >= 256) throw new ManagedAgentError()
          scope.turn = { number: fact.turn, seq: fact.seq, ended: false }; scope.turns.set(fact.turn, scope.turn)
          scope.started = true; scope.ended = false; scope.claimed = false
        } else if (fact.kind === 'claim') {
          const input = scope.inputs.get(fact.messageId)
          if (!scope.turn || scope.turn.number !== fact.turn || !input?.inserted || input.claimed !== undefined) {
            throw new ManagedAgentError()
          }
          if (!scope.turn.anchor) {
            const admitted = run.command.startTurn({ sessionId: scope.agent.session.id, startSeq: scope.turn.seq,
              messageId: input.messageId, operationId: input.operation })
            if (!admitted.admitted) throw new ManagedAgentError()
            scope.turn.anchor = input
          }
          input.claimed = fact.turn; scope.claimed = true
        } else if (fact.kind === 'tool-start') {
          if (!scope.turn || scope.turn.number !== fact.turn || !scope.claimed || scope.ended
            || scope.calls.get(fact.callId)?.open || run.callCount >= 2048) throw new ManagedAgentError()
          scope.calls.set(fact.callId, { seq: fact.seq, open: true }); run.callCount++
        } else if (fact.kind === 'reserved') {
          const call = scope.calls.get(fact.callId)
          if (!scope.turn || scope.turn.number !== fact.turn || !call?.open
            || call.seq !== fact.callSeq || call.reservedId) throw new ManagedAgentError()
          call.reservedId = fact.messageId
        } else if (fact.kind === 'tool-end') {
          const call = scope.calls.get(fact.callId)
          if (!scope.turn || scope.turn.number !== fact.turn || !call?.open
            || call.reservedId !== fact.messageId) throw new ManagedAgentError()
          call.open = false; call.messageId = fact.messageId; call.event = fact.event; call.failed = fact.failed
        } else {
          if (!scope.turn || scope.turn.number !== fact.turn || !scope.claimed || scope.ended
            || !run.command.endTurn(scope.agent.session.id, scope.turn.seq, fact.seq)) throw new ManagedAgentError()
          scope.ended = true; scope.turn.ended = true; scope.outcome = fact.outcome
        }
      }
    } finally { draining = false }
  }
  function admissible(scope: AgentScope | undefined = active) {
    current()
    const run = active
    if (poison || disposing || !run || !scope || run.abort.signal.aborted || !scope.claimed || !scope.turn || scope.ended
      || queue.length || run.command.phase !== 'open') throw new ManagedAgentError()
    if (scope !== run) {
      const child = run.children.get(scope.agent)
      if (!child || child.scope !== scope || child.binding.child !== scope.agent
        || child.binding.session !== scope.agent.session || ctx.agents.get(scope.agent.id) !== scope.agent) throw new ManagedAgentError()
      const inserted = scope.inputs.get(child.binding.request.initialMessage.id)?.inserted
      if (!inserted) throw new ManagedAgentError()
      child.assertCurrent()
      child.binding.writer.encodedEntry(inserted)
    }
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
      const recovery = await createSessionCommandJournal(session, ctx.sessionPersistence, {
        signal: lifecycle.signal, ...options.children ? { participants: options.children.participants } : {},
        owner: { assertCurrent() { current(); if (poison) throw new ManagedAgentError() } } })
      signal.throwIfAborted(); current(); emptyInbox()
      if (recovery.status !== 'ready') throw new ManagedAgentError()
      const recovered = recovery
      recoveredReady = true
      const journal = recovered.journal
      const writer = ctx.sessionPersistence.durableLog(session)
      if (!writer) throw new ManagedAgentError()
      const completionWriter = writer
      checkWriter = () => { if (lastManaged) writer.encodedEntry(lastManaged) }
      const root = new ManagedCommandRoot(session.id, { clock: options.clock, authority: options.authority, journal }, recovered.prior)

      async function admit(
        effect: PermitEffect, install: (guard: DispatchGuard) => void, exact: () => void, scope: AgentScope | undefined = active,
      ) {
        try {
          exact(); drain()
          if (!scope) throw new ManagedAgentError()
          const run = admissible(scope), turn = scope.turn
          await recovered.acknowledgePrefix()
          exact(); drain(); if (admissible(scope) !== run || scope.turn !== turn) throw new ManagedAgentError()
          if (!turn?.anchor) throw new ManagedAgentError()
          const permit = await run.command.requestPermit(turn.anchor.operation, effect)
          exact(); drain(); if (!permit.granted || admissible(scope) !== run || scope.turn !== turn) throw new ManagedAgentError()
          const guardToken = {}; guards.set(guardToken, scope)
          try {
            install({
              signal: run.abort.signal,
              run<T>(start: () => T): T {
                if (!guards.has(guardToken)) throw new ManagedAgentError()
                exact(); drain(); if (admissible(scope) !== run || scope.turn !== turn) throw new ManagedAgentError()
                const outcome = run.command.dispatch(permit.permit, start)
                if (!outcome.dispatched) throw new ManagedAgentError()
                return outcome.value
              },
              dispose() { guards.delete(guardToken); notifyGuards?.(); changed() },
            })
          } catch (error) { guards.delete(guardToken); notifyGuards?.(); changed(); throw error }
        } catch (error) { fail(); throw error }
      }
      function exactJob(request: JobCompletionRequest) {
        const run = active, work = run && [...run.jobs].find(job => job.request.id === request.id)
        if (!run || !work || request.owner !== agent || work.request.owner !== request.owner
          || request.completionMessageId !== work.notice.messageId) throw new ManagedAgentError()
        return { run, work }
      }
      async function ack(event: SessionEvent) {
        current(); completionWriter.encodedEntry(event)
        const result = await completionWriter.acknowledge()
        current(); completionWriter.encodedEntry(event); completionWriter.encodedEntry(result.through)
        if (result.liveFromSeq > event.seq || result.through.seq < event.seq) throw new ManagedAgentError()
        return result.through.seq
      }
      const goalAdmission: GoalAdmission = {
        changed,
        mutate(request, commit) {
          try {
            current(); drain()
            const run = active
            if (!run || poison || disposing || run.command.phase !== 'open' || run.abort.signal.aborted
              || options.clock.monotonicNow() >= run.deadlineMono
              || request.agent !== agent || request.session !== session) throw new ManagedAgentError()
            const initiator = ctx.agents.currentInitiator()
            const call = request.toolCall && run.calls.get(request.toolCall.rootCallId)
            let cause: import('./types.ts').OperationCause
            if (request.driver) {
              const previous = run.goals.findLast(goal => goal.id === request.previous?.id && goal.revision === request.previous.revision)
              if (request.driver !== goalRegistration?.driver || !previous
                || !['pause', 'block'].includes(request.change.operation)) throw new ManagedAgentError()
              cause = { kind: 'operation', operationId: previous.operation }
            } else {
              if (initiator !== agent || !run.turn || !call?.open || !call.reservedId || !request.toolCall
                || run.ended || !run.claimed) throw new ManagedAgentError()
              cause = { kind: 'tool', sessionId: session.id, turnStartSeq: run.turn.seq,
                callId: request.toolCall.callId, rootCallId: request.toolCall.rootCallId }
            }
            if (run.goalMutations.length >= 2048) throw new ManagedAgentError()
            if (request.activation === 'armed' && request.change.operation !== 'clear') {
              const goal = request.change.goal
              const admitted = run.command.admit(cause, { kind: 'goal', goalId: goal.id, revision: goal.revision })
              if (!admitted.admitted) throw new ManagedAgentError()
              run.goals.push({ operation: admitted.operationId, id: goal.id, revision: goal.revision })
            }
            expectedGoalChange = request
            let receipt: GoalMutationReceipt
            try { receipt = commit() } finally { expectedGoalChange = undefined }
            if (receipt.event.type !== 'goal/change' || JSON.stringify(receipt.event.data) !== JSON.stringify(request.change)) throw new ManagedAgentError()
            completionWriter.encodedEntry(receipt.event)
            run.goalMutations.push(receipt); changed()
            return receipt
          } catch (error) { fail(); throw error }
        },
        deliver(request, publish) {
          const run = active
          if (!run) { fail(); return Promise.resolve(Object.freeze({ request, state: 'unresolved' })) }
          const bytes = JSON.stringify(request.message)
          const old = run.goalDeliveries.get(request.message.id)
          if (old) {
            if (old.request !== request) { fail(); return Promise.resolve(Object.freeze({ request, state: 'unresolved' })) }
            return old.promise
          }
          let work: OwnedGoalDelivery | undefined
          const promise = Promise.resolve().then(async (): Promise<GoalDeliveryReceipt> => {
            try {
              const exact = () => {
                current(); drain()
                if (active !== run || poison || disposing || run.abort.signal.aborted || run.command.phase !== 'open'
                  || options.clock.monotonicNow() >= run.deadlineMono
              || request.agent !== agent || request.session !== session) throw new ManagedAgentError()
                const goal = goals?.get(agent)
                if (!goal || goal.id !== request.ref.id || goal.revision !== request.ref.revision) throw new ManagedAgentError()
                if (request.kind === 'round') {
                  const source = request.message.source
                  if (request.driver !== goalRegistration?.driver || goal.activation !== 'armed' || goal.phase !== 'active'
                    || source.kind !== 'goal' || source.goalId !== goal.id || source.revision !== goal.revision
                    || source.round !== goal.roundsStarted + 1) throw new ManagedAgentError()
                } else {
                  const call = run.calls.get(request.rootCallId)
                  if (ctx.agents.currentInitiator() !== agent || !call?.open || !call.reservedId
                    || String(request.message.source.kind) !== 'tool-goal' || !['complete', 'blocked'].includes(goal.phase)) throw new ManagedAgentError()
                }
              }
              exact()
              let cause: import('./types.ts').OperationCause
              if (request.kind === 'round') {
                const goal = run.goals.findLast(goal => goal.id === request.ref.id && goal.revision === request.ref.revision)
                if (!goal) throw new ManagedAgentError()
                cause = { kind: 'operation', operationId: goal.operation }
              } else {
                if (!run.turn) throw new ManagedAgentError()
                cause = { kind: 'tool', sessionId: session.id, turnStartSeq: run.turn.seq,
                  callId: request.callId, rootCallId: request.rootCallId }
              }
              const source = request.message.source
              const admitted = run.command.admit(cause, { kind: 'delivery', sessionId: session.id, messageId: request.message.id,
                ...source.kind === 'goal' ? { round: source.round } : {} })
              const count = Buffer.byteLength(bytes)
              if (!admitted.admitted || run.inputs.has(request.message.id) || run.inputBytes + count > 4 * 1024 * 1024
                || run.goalDeliveries.size >= 2048) throw new ManagedAgentError()
              const input: Input = { operation: admitted.operationId, messageId: request.message.id, bytes }
              work = { request, input, promise, entered: false }
              run.inputBytes += count; run.inputs.set(input.messageId, input); run.goalDeliveries.set(input.messageId, work)
              if (!await journal.flush()) throw new ManagedAgentError()
              exact()
              work.entered = true
              publish(request.message)
              exact()
              return Object.freeze({ request, state: 'accepted' })
            } catch {
              if (run.abort.signal.aborted && !poison && !work?.entered && active === run) {
                try {
                  current()
                  if (work?.input.inserted || work?.input.committed || work?.input.claimed !== undefined) throw new ManagedAgentError()
                  return Object.freeze({ request, state: 'not-started' })
                } catch (_authorityUnavailable) { /* Current ownership cannot certify the unstarted reservation. */ }
              }
              fail(); return Object.freeze({ request, state: 'unresolved' })
            }
            finally { changed() }
          })
          return promise
        },
      }
      if (goals) {
        goalRegistration = goals.attachAdmission(agent, goalAdmission)
        listeners.push(() => goalRegistration?.dispose())
        await goalRegistration.driver.join()
        current()
      }
      function retain(work: OwnedJob, receipt: CompletionReceipt) {
        if (work.receipt) return work.receipt
        work.receipt = Object.freeze(receipt); work.decision.resolve(work.receipt); changed()
        return work.receipt
      }
      function unresolved(work: OwnedJob) {
        fail()
        return retain(work, { state: 'unresolved', id: work.request.id, completionMessageId: work.notice.messageId })
      }
      async function collected(work: OwnedJob, run: NonNullable<typeof active>): Promise<CompletionReceipt> {
        try {
          while (work.collector?.open) {
            const pending = nextChange(); drain()
            if (poison || active !== run) throw new ManagedAgentError()
            if (work.collector.open) await pending
          }
          const call = work.collector
          if (!call?.event || call.failed || !call.reservedId || call.messageId !== call.reservedId) throw new ManagedAgentError()
          const throughSeq = await ack(call.event)
          if (active !== run || poison || work.entered) throw new ManagedAgentError()
          return retain(work, { state: 'durable', disposition: 'collected', id: work.request.id,
            completionMessageId: work.notice.messageId, evidenceSeq: call.event.seq, throughSeq })
        } catch { return unresolved(work) }
      }
      async function canceled(work: OwnedJob, run: NonNullable<typeof active>): Promise<CompletionReceipt> {
        current(); drain()
        const input = work.notice
        if (work.entered || input.inserted || input.claimed !== undefined
          || agent.inbox.nextStep.some(message => message.id === input.messageId)
          || agent.inbox.nextTurn.some(message => message.id === input.messageId)) throw new ManagedAgentError()
        if (!run.command.settle(input.operation, 'not-started')) throw new ManagedAgentError()
        const event = lastManaged
        if (!event) throw new ManagedAgentError()
        const throughSeq = await ack(event)
        return retain(work, { state: 'durable', disposition: 'canceled', id: work.request.id,
          completionMessageId: input.messageId, evidenceSeq: event.seq, throughSeq })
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
            const noticeAdmission = run.command.admit({ kind: 'operation', operationId: admitted.operationId },
              { kind: 'delivery', sessionId: session.id, messageId: request.completionMessageId })
            if (!noticeAdmission.admitted || run.inputs.has(request.completionMessageId)
              || run.jobs.size >= 2048) throw new ManagedAgentError()
            const notice: Input = { operation: noticeAdmission.operationId, messageId: request.completionMessageId }
            run.inputs.set(notice.messageId, notice)
            done = Promise.withResolvers<void>()
            const work: OwnedJob = { operation: admitted.operationId, delivery: delivery.operationId,
              call, joined: done.promise,
              notice, request, decision: Promise.withResolvers<CompletionReceipt>() }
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
                  work.notStarted = true; joined.resolve(); changed(); return
                }
                if (outcome.execution) work.execution = outcome.execution
                if (outcome.state === 'unknown') fail()
                if (!work.execution) { joined.resolve(); fail(); return }
                if (run.abort.signal.aborted || poison) cancelJob(work)
                void work.execution.joined.then((result) => { work.outcome = result }, () => { fail() })
                  .finally(() => { joined.resolve(); changed() })
              },
            }
          } catch (error) {
            if (ownedJob) ownedJob.notStarted = true
            done?.resolve(); fail(); throw error
          }
        },
        refuseCompletion(request) {
          const { work } = exactJob(request)
          work.refusal ??= Object.freeze({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId })
          work.receipt = work.refusal; work.decision.resolve(work.refusal)
          fail()
          return work.refusal
        },
        publishCompletion(request, inputMessage, publish) {
          const { run, work } = exactJob(request)
          const message = freezeMessage(inputMessage), bytes = JSON.stringify(message)
          if (message.id !== work.notice.messageId || (work.publishBytes !== undefined && work.publishBytes !== bytes)) {
            return Promise.resolve(unresolved(work))
          }
          try { current() } catch { return Promise.resolve(unresolved(work)) }
          if (work.receipt) return Promise.resolve(work.receipt)
          if (work.publishing) return work.publishing
          work.publishBytes = bytes
          work.publishing = Promise.resolve().then(async () => {
            try {
              if (work.collection) return await work.collection
              current(); drain()
              if (active !== run || poison) throw new ManagedAgentError()
              if (run.abort.signal.aborted || run.command.phase !== 'open' || disposing) return await canceled(work, run)
              if (run.inputBytes + Buffer.byteLength(bytes) > 4 * 1024 * 1024) throw new ManagedAgentError()
              run.inputBytes += Buffer.byteLength(bytes); work.notice.bytes = bytes
              if (!lastManaged) throw new ManagedAgentError()
              await ack(lastManaged)
              current(); drain()
              if (work.collection) return await work.collection
              if (active !== run || poison || disposing || run.abort.signal.aborted
                || run.command.phase !== 'open'
                || options.clock.wallNow() >= run.deadlineAt
                || options.clock.monotonicNow() >= run.deadlineMono) throw new ManagedAgentError()
              if (work.collection) return await work.collection
              work.entered = true
              publish(message)
              if (!work.notice.inserted) throw new ManagedAgentError()
              const event = work.notice.inserted
              const throughSeq = await ack(event)
              if (active !== run || poison) throw new ManagedAgentError()
              return retain(work, { state: 'durable', disposition: 'published', id: request.id,
                completionMessageId: request.completionMessageId, evidenceSeq: event.seq, throughSeq })
            } catch { return unresolved(work) }
          })
          return work.publishing
        },
        trackCollection(request, identity): CompletionTicket {
          const { run, work } = exactJob(request)
          try { current() } catch { return { receipt: Promise.resolve(unresolved(work)) } }
          drain()
          if (work.receipt) return { receipt: Promise.resolve(work.receipt) }
          if (work.entered) return { receipt: work.decision.promise }
          const call = run.calls.get(identity.rootCallId)
          if (ctx.agents.currentInitiator() !== agent || !call?.open || !call.reservedId || work.entered) {
            return { receipt: Promise.resolve(unresolved(work)) }
          }
          if (work.collector && work.collector !== call) return { receipt: Promise.resolve(unresolved(work)) }
          work.collector = call
          work.collection ??= Promise.resolve().then(() => collected(work, run))
          return Object.freeze({ receipt: work.collection })
        },
      }
      if (jobs) listeners.push(jobs.attachAdmission(agent, jobAdmission))
      function listenScope(agent: Agent, getScope: () => AgentScope | undefined) {
        const session = agent.session, offs: (() => void)[] = []
        const inbox = { 'next-turn': [] as MessageId[], 'next-step': [] as MessageId[] }
        const contexts = new Map<MessageId, { bytes: string; message: UserMessage; consumed: boolean }>()
        offs.push(ctx.on('agent/runtime-context-admission', async ({ agent: subject, message, turn, signal, install }, next) => {
          if (subject !== agent) return next()
          try {
            signal.throwIfAborted(); drain()
            const scope = getScope()
            if (!scope) throw new ManagedAgentError()
            const run = admissible(scope), currentTurn = scope.turn
            if (!currentTurn || currentTurn.number !== turn || !currentTurn.anchor || contexts.has(message.id)) {
              throw new ManagedAgentError()
            }
            const bytes = JSON.stringify(message), input = scope.inputs.get(message.id)
            let assertMessage: () => void
            if (input) {
              assertMessage = () => {
                if (scope.inputs.get(message.id) !== input || !input.inserted || !input.observed
                  || input.claimed !== turn || input.committed || input.bytes !== bytes || JSON.stringify(message) !== bytes) {
                  throw new ManagedAgentError()
                }
              }
              assertMessage()
            } else {
              if (run.contextCount >= 2048 || run.inputBytes + Buffer.byteLength(bytes) > 4 * 1024 * 1024) throw new ManagedAgentError()
              const record = { bytes, message, consumed: false }
              contexts.set(message.id, record); run.contextCount++; run.inputBytes += Buffer.byteLength(bytes)
              assertMessage = () => {
                if (record.consumed || record.message !== message || JSON.stringify(message) !== bytes) throw new ManagedAgentError()
              }
            }
            await recovered.acknowledgePrefix()
            signal.throwIfAborted(); drain()
            if (admissible(scope) !== run || scope.turn !== currentTurn) throw new ManagedAgentError()
            assertMessage()
            install(() => {
              try {
                signal.throwIfAborted(); drain()
                if (admissible(scope) !== run || scope.turn !== currentTurn) throw new ManagedAgentError()
                assertMessage()
              } catch (error) { fail(); throw error }
            })
            await next()
          } catch (error) { fail(); throw error }
        }))
        offs.push(ctx.on('tools/result-reserved', (reservation) => {
          if (reservation.agent !== agent || reservation.session !== session) return
          try { capture({ kind: 'reserved', turn: reservation.turn, callId: reservation.callId,
            callSeq: reservation.callSeq, messageId: reservation.messageId }, getScope()) } catch { fail() }
        }))
        offs.push(ctx.on('session/event', (subject, event) => {
          if (subject !== session) return
          if (agent === rootAgent && event.type === 'managed-command/record') lastManaged = event
          try {
            if (event.type === 'goal/change' && active) {
              if (!expectedGoalChange || JSON.stringify(event.data) !== JSON.stringify(expectedGoalChange.change)) {
                throw new ManagedAgentError()
              }
            }
            if (event.type === 'agent/inbox/spliced') {
              const queue = inbox[event.data.target], removed = queue.splice(event.data.start, event.data.removedCount ?? 0,
                ...event.data.inserted.map(message => message.id))
              const run = getScope()
              for (const message of event.data.inserted) {
                const input = run?.inputs.get(message.id)
                if (!input || input.inserted || input.bytes !== JSON.stringify(message)) throw new ManagedAgentError()
                input.inserted = event
              }
              if (event.data.outcome === 'canceled') for (const id of removed) {
                const input = run?.inputs.get(id)
                if (!input || input.claimed !== undefined) throw new ManagedAgentError()
                input.canceled = event
              }
              changed()
            } else if (event.type === 'user/message') {
              const context = contexts.get(event.data.id)
              if (context) {
                if (context.consumed || context.bytes !== JSON.stringify(event.data)) throw new ManagedAgentError()
                context.consumed = true
              } else {
                const input = getScope()?.inputs.get(event.data.id)
                if (!input || input.committed || input.bytes !== JSON.stringify(event.data)) throw new ManagedAgentError()
                input.committed = event
              }
              changed()
            }
            if (event.type === 'tool/call') capture({ kind: 'tool-start', seq: event.seq, turn: event.data.turn, callId: event.data.callId }, getScope())
            else if (event.type === 'tool/result') capture({ kind: 'tool-end', turn: event.data.turn, callId: event.data.message.toolCallId, messageId: event.data.message.id, event, failed: event.data.message.isError === true }, getScope())
            else if (event.type === 'turn/start') capture({ kind: 'start', seq: event.seq, turn: event.data.turn }, getScope())
            else if (event.type === 'turn/end') {
              let outcome: 'done' | 'stopped' | 'failed' = 'failed'
              if (event.data.reason.kind === 'completed') outcome = 'done'
              else if (event.data.reason.kind === 'aborted') outcome = 'stopped'
              capture({ kind: 'end', seq: event.seq, turn: event.data.turn, outcome }, getScope())
            }
          } catch { fail() }
        }))
        offs.push(ctx.on('agent/inbox/inserted', ({ agent: subject, message }) => {
          if (subject !== agent) return
          try {
            const input = getScope()?.inputs.get(message.id)
            if (!input?.inserted || input.observed || input.bytes !== JSON.stringify(message)) { fail(); return }
            input.observed = true
          } catch { fail() }
        }))
        offs.push(ctx.on('agent/inbox/claimed', ({ agent: subject, message, turn }) => {
          if (subject !== agent) return
          try {
            const input = getScope()?.inputs.get(message.id)
            if (!input?.inserted || !input.observed || input.bytes !== JSON.stringify(message)) { fail(); return }
            capture({ kind: 'claim', turn, messageId: message.id }, getScope())
          } catch { fail() }
        }))
        offs.push(ctx.on('llm/dispatch-admission', async (_request, install) => {
          const initiator = ctx.agents.currentInitiator()
          if (initiator !== undefined && initiator !== agent) return
          await admit('model', install, () => { if (ctx.agents.currentInitiator() !== agent) throw new ManagedAgentError() }, getScope())
        }))
        offs.push(ctx.on('tools/dispatch-admission', async (exec, install) => {
          if (exec.agent !== undefined && exec.agent !== agent) return
          const callId = exec.callId, rootCallId = exec.rootCallId, execution = exec
          try { drain() } catch (error) { fail(); throw error }
          const rootCall = getScope()?.calls.get(rootCallId)
          await admit('tool', install, () => {
            if (execution.agent !== agent || ctx.agents.currentInitiator() !== agent
            || execution.callId !== callId || execution.rootCallId !== rootCallId
            || !rootCall?.open || !rootCall.reservedId || getScope()?.calls.get(rootCallId) !== rootCall) throw new ManagedAgentError()
          }, getScope())
        }))

        return () => { for (const off of offs) off() }
      }
      listeners.push(listenScope(agent, () => active))

      function installChildren(run: NonNullable<typeof active>) {
        if (!childRuntime) return
        const factory = recovered.createChildAdmission
        if (!factory) throw new ManagedAgentError()
        const causes = new Map<SubagentAdmissionRequest, Extract<import('./types.ts').OperationCause, { kind: 'tool' }>>()
        run.childAdmission = factory(run.command, agent, childRuntime, (request, newEffect = true) => {
          current(); drain()
          if (active !== run || poison || request.root !== agent || request.parent !== agent || request.session !== session) {
            throw new ManagedAgentError()
          }
          const retained = causes.get(request)
          if (retained) {
            if (newEffect) {
              admissible()
              const call = run.calls.get(request.toolCall.rootCallId)
              if (!call?.open || !call.reservedId || run.turn?.seq !== retained.turnStartSeq) throw new ManagedAgentError()
            }
            return retained
          }
          admissible()
          const call = run.calls.get(request.toolCall.rootCallId), turn = run.turn
          if (!turn || !call?.open || !call.reservedId || ctx.agents.currentInitiator() !== agent) throw new ManagedAgentError()
          const cause = Object.freeze({ kind: 'tool' as const, sessionId: session.id, turnStartSeq: turn.seq,
            callId: request.toolCall.callId, rootCallId: request.toolCall.rootCallId })
          causes.set(request, cause); return cause
        }, {
          bound(binding, operationId) {
            current(); drain()
            if (active !== run || poison || run.children.has(binding.child) || binding.child.inbox.nextTurn.length
              || binding.child.inbox.nextStep.length) throw new ManagedAgentError()
            const bytes = JSON.stringify(binding.request.initialMessage)
            if (run.inputBytes + Buffer.byteLength(bytes) > 4 * 1024 * 1024) throw new ManagedAgentError()
            const scope = createAgentScope(binding.child, { operation: operationId, messageId: binding.request.initialMessage.id, bytes })
            run.inputBytes += Buffer.byteLength(bytes)
            const releases: (() => void)[] = []
            const completion = childRuntime.completionOf(binding)
            const childChecks: (() => void)[] = []
            const work = { binding, scope, completion,
              assertCurrent: () => { for (const check of childChecks) check() },
              release: () => { for (const off of releases.splice(0)) off() }, input: undefined as Input | undefined }
            run.children.set(binding.child, work)
            // Rejection handlers are attached before releasing any child producer.
            void completion.then((receipt) => { if (receipt.state !== 'joined') fail(); changed() }, () => { fail(); changed() })
            try {
              if (jobs) releases.push(jobs.attachAdmission(binding.child, {
                admit() { return Promise.reject(new ManagedAgentError()) },
                refuseCompletion() { throw new ManagedAgentError() },
                publishCompletion() { return Promise.reject(new ManagedAgentError()) },
                trackCollection() { throw new ManagedAgentError() },
              }))
              if (goals) {
                const registration = goals.attachAdmission(binding.child, {
                  changed,
                  mutate() { throw new ManagedAgentError() },
                  deliver() { return Promise.reject(new ManagedAgentError()) },
                })
                childChecks.push(() => { registration.assertCurrent() })
                releases.push(() => { registration.dispose() })
              }
              releases.push(listenScope(binding.child, () => active === run ? scope : undefined))
              current()
            } catch (error) { fail(); throw error }
          },
          async beforeReturn(binding, operationId, message) {
            current(); drain()
            const work = run.children.get(binding.child)
            if (work) {
              while ([...guards.values()].some(scope => scope === work.scope)) await nextChange()
              current(); drain(); work.assertCurrent()
            }
            if (active !== run || !work || work.binding !== binding || !work.scope.ended || !work.scope.claimed
              || [...work.scope.calls.values()].some(call => call.open) || work.input || run.inputs.has(message.id)) {
              throw new ManagedAgentError()
            }
            const bytes = JSON.stringify(message)
            if (run.inputBytes + Buffer.byteLength(bytes) > 4 * 1024 * 1024 || run.inputs.size >= 2048) {
              throw new ManagedAgentError()
            }
            const admitted = run.command.admit({ kind: 'operation', operationId },
              { kind: 'delivery', sessionId: session.id, messageId: message.id })
            if (!admitted.admitted) throw new ManagedAgentError()
            work.input = { operation: admitted.operationId, messageId: message.id, bytes }
            run.inputs.set(message.id, work.input); run.inputBytes += Buffer.byteLength(bytes)
            await recovered.acknowledgePrefix()
            current(); drain()
            if (active !== run || poison) throw new ManagedAgentError()
          },
        })
      }
      if (childRuntime) {
        childRegistration = childRuntime.attachAdmission(agent, {
          continuation(childId) {
            current(); drain(); admissible()
            return active?.childAdmission?.continuation?.(childId)
          },
          assertCurrent(request) {
            if (!active?.childAdmission) throw new ManagedAgentError()
            active.childAdmission.assertCurrent(request)
          },
          async prepare(request) {
            if (!active?.childAdmission) throw new ManagedAgentError()
            return active.childAdmission.prepare(request)
          },
        })
      }

      async function finish(run: NonNullable<typeof active>): Promise<CommandResult> {
        try {
          // Re-enter only when the owned job set changes after a joined driver;
          // every pass awaits concrete work/notice promises, never idle polling.
          let joinedCount = -1, childCount = -1
          while (true) {
            await agent.whenIdle(); drain()
            const admitted = [...run.jobs]; joinedCount = admitted.length
            const children = [...run.children.values()]; childCount = children.length
            await Promise.all(children.map(child => child.completion))
            drain()
            await Promise.all(admitted.map(job => job.joined))
            await Promise.all(admitted.map(async (job) => {
              if (!job.notStarted) await job.decision.promise
              const completed = await job.request.completion.receipt
              if (!job.notStarted && completed !== job.receipt) throw new ManagedAgentError()
            }))
            await agent.whenIdle(); drain()
            if (goalRegistration) {
              await goalRegistration.driver.join(); drain()
              await Promise.all([...run.goalDeliveries.values()].map(work => work.promise))
              await agent.whenIdle(); drain()
              if (poison) throw new ManagedAgentError()
              const wake = nextChange()
              if (goals?.get(agent)?.activation === 'armed' || !goalRegistration.driver.settled()) {
                await wake
                continue
              }
            }
            if (joinedCount === run.jobs.size && childCount === run.children.size) break
          }
          goalRegistration?.driver.close()
          await goalRegistration?.driver.join()
          await run.cancel
          while (guards.size) await new Promise<void>((resolve) => { notifyGuards = resolve })
          notifyGuards = undefined
          current(); emptyInbox(); drain()
          if (poison || !run.inputs.get(run.message.id)?.inserted || !run.claimed || !run.ended || active !== run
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
              if (!run.command.settle(job.operation, 'not-started') || !run.command.settle(job.delivery, 'not-started')
                || !run.command.settle(job.notice.operation, 'not-started')) throw new ManagedAgentError()
              continue
            }
            if (!job.receipt || job.receipt.state !== 'durable') throw new ManagedAgentError()
            if (job.receipt.disposition === 'published') {
              if (job.notice.canceled) await ack(job.notice.canceled)
              else {
                const turn = job.notice.claimed === undefined ? undefined : run.turns.get(job.notice.claimed)
                if (!job.notice.committed || !turn?.ended) throw new ManagedAgentError()
                await ack(job.notice.committed)
              }
            }
            if (job.receipt.disposition !== 'canceled'
              && !run.command.settle(job.notice.operation, job.notice.canceled ? 'stopped' : 'done')) throw new ManagedAgentError()
            if (!job.outcome || job.call.open || !job.call.messageId
              || job.call.messageId !== job.call.reservedId) throw new ManagedAgentError()
            let result: 'done' | 'failed' | 'stopped' = 'failed'
            if (job.outcome.status === 'completed') result = 'done'
            else if (job.outcome.status === 'killed') result = 'stopped'
            if (!run.command.settle(job.operation, result) || !run.command.settle(job.delivery, 'done')) throw new ManagedAgentError()
          }
          for (const mutation of run.goalMutations) await ack(mutation.event)
          for (const work of run.goalDeliveries.values()) {
            const receipt = await work.promise
            const input = work.input
            if (receipt.state === 'not-started') {
              if (work.entered || input.inserted || input.committed || input.claimed !== undefined
                || !run.command.settle(input.operation, 'not-started')) throw new ManagedAgentError()
              continue
            }
            if (receipt.state !== 'accepted' || !work.entered) throw new ManagedAgentError()
            if (input.canceled) await ack(input.canceled)
            else {
              const turn = input.claimed === undefined ? undefined : run.turns.get(input.claimed)
              if (!input.committed || !turn?.ended) throw new ManagedAgentError()
              await ack(input.committed)
            }
            if (!run.command.settle(input.operation, input.canceled ? 'stopped' : 'done')) throw new ManagedAgentError()
          }
          for (const child of run.children.values()) {
            const receipt = await child.completion, input = child.input
            if (receipt.state !== 'joined' || !input) throw new ManagedAgentError()
            if (input.canceled) await ack(input.canceled)
            else {
              const turn = input.claimed === undefined ? undefined : run.turns.get(input.claimed)
              if (!input.committed || !turn?.ended) throw new ManagedAgentError()
              await ack(input.committed)
            }
            if (!run.command.settle(input.operation, input.canceled ? 'stopped' : 'done')) throw new ManagedAgentError()
            child.release()
          }
          for (const goal of run.goals) {
            if (!run.command.settle(goal.operation, run.abort.signal.aborted ? 'stopped' : 'done')) throw new ManagedAgentError()
          }
          current(); emptyInbox(); drain()
          if (poison || (goalRegistration && !goalRegistration.driver.settled())) throw new ManagedAgentError()
          // No await between the final joined state check and selecting the cut.
          run.command.settle(run.command.promptOperationId, run.outcome)
        } catch {
          fail()
          await run.cancel
          await childRegistration?.join()
          await Promise.all([...run.children.values()].map(child => child.completion))
          await goalRegistration?.driver.join()
          await Promise.all([...run.goalDeliveries.values()].map(work => work.promise))
          await Promise.all([...run.jobs].map(async (job) => {
            await job.joined
            await job.publishing; await job.collection; await job.request.completion.receipt
          }))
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
              goalRegistration?.driver.begin()
              const abort = new AbortController()
              const result = root.open(request, abort)
              if (!result.opened) return Promise.resolve(result)
              run = { agent, children: new Map(), command: result.command, deadlineAt: request.deadlineAt,
                deadlineMono: options.clock.monotonicNow() + Math.max(0, request.deadlineAt - options.clock.wallNow()),
                abort, message, messageBytes, inserted: false, claimed: false,
                started: false, ended: false, turns: new Map(),
                inputs: new Map([[message.id, { operation: result.command.promptOperationId,
                  messageId: message.id, bytes: messageBytes }]]),
                inputBytes: Buffer.byteLength(messageBytes), contextCount: 0, calls: new Map(), jobs: new Set(), goals: [], goalMutations: [], goalDeliveries: new Map(), callCount: 0, outcome: 'failed' }
              active = run
              installChildren(run)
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
            await childRegistration?.dispose()
            for (const child of run?.children.values() ?? []) child.release()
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
    try {
      await childRegistration?.dispose()
    } finally {
      options.signal?.removeEventListener('abort', onAbort)
      for (const off of listeners.splice(0)) off()
      lifecycle.abort()
      if (owned[attachment] === token) Reflect.deleteProperty(owned, attachment)
    }
    throw error
  }
}
