/**
 * The background-job Service Definition (`ctx.jobs`). It owns the contract for
 * job ids, session-scoped access, lifecycle state, the per-job output ring —
 * one bounded stream that the model consumes through a registry-kept cursor
 * and that any number of observers read at absolute byte offsets — and the
 * event stream announcing every commit, while producers retain their
 * execution resources. The process-local registry lives in
 * `@deepseek-ai/dsh-jobs-local`.
 * @module @deepseek-ai/dsh-jobs
 */

import { Context, Service } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { JobError } from './error.ts'
import type { SessionId, UserMessage } from '@deepseek-ai/dsh-session'
import { installJobArchiveAdmission } from './archive-admission.ts'
import type { JobToolCall, JobOutcome, JobSettleCause, JobEvents, JobId, JobOutputRead, JobRead, JobSpec, JobView } from './types.ts'

export { JobId } from './brand.ts'
export { JOB_ERROR_CODES, JobError, type JobErrorCode } from './error.ts'
export type {
  JobAppendOptions,
  JobChannel,
  JobChunk,
  JobEvent,
  JobEventFilter,
  JobEventListener,
  JobEvents,
  JobHandle,
  JobHooks,
  JobKind,
  JobKindMap,
  JobOutcome,
  JobOutputRead,
  JobOutputSource,
  JobRead,
  JobRegisteredData,
  JobSettledData,
  JobSettleCause,
  JobSourceRead,
  JobSpec,
  JobStatus,
  JobToolCall,
  JobView,
} from './types.ts'

declare module '@deepseek-ai/cordis' {
  interface Context {
    jobs: JobRegistry
  }
}

/**
 * Abstract background job registry. Subclass, implement the abstract members,
 * and load the subclass as a plugin — it registers as `ctx.jobs` (one
 * implementation per context; loading a second throws, which is cordis'
 * standard duplicate-service behavior).
 *
 * Implementations must honor these semantics:
 * - Registrations outlive producer and controller fibers. Owner and
 *   service disposal cancel live work and await compliant producers; a
 *   throwing teardown cancel force-fails only the record. Such settlements
 *   announce `cause: 'teardown'`, because a job whose owner is being destroyed
 *   has no reader left.
 * - Owned-job access is fenced by the owner's session id. Ids are
 *   predictable, so authorization — not secrecy — is the boundary.
 * - Settlement is first-wins: one terminal record, released waiters, then one
 *   round of contained event delivery, even against a late producer outcome.
 *   The `settled` event follows every released waiter and reports whether it
 *   released one (`awaited`), so a completion reporter can skip settlements a
 *   waiting caller already collected.
 * - A settled record stays listed until its owner's disposal, service
 *   disposal, or an explicit {@link remove} by a caller that collected the
 *   terminal state itself and never handed the id out.
 * - {@link start} refuses work while no attached job controller serves the
 *   spec's owner, so a producer cannot start work that owner cannot collect
 *   or stop. One registry serves every composition in the process, so this
 *   question — and event delivery under `{ owners: 'scope' }` — is
 *   owner-relative rather than process-wide: registrations made from an
 *   unscoped context serve every owner, and registrations made under an agent
 *   composition's scope serve exactly the agents composed under it.
 * - Every job owns one output ring. Pull sources named by the spec are pumped
 *   by the registry and drained once more before settlement; pushed appends
 *   land whole. The model's consuming cursor and observers' absolute offsets
 *   read the same bytes and never disturb each other.
 * - Ring retention is bounded. Appends past the live cap drop the oldest
 *   retained bytes; a reader below the retained window gets a lossy read,
 *   never an error. Settlement trims retention to the settled cap and ends
 *   the stream; the ring has no separate lifecycle.
 */
export abstract class JobRegistry extends Service {
  constructor(ctx: Context) {
    // `abstract` erases at runtime, so a composition row naming this package
    // would register a ctx.jobs with no method implementations and fail far
    // from the misconfiguration. Fail loud at load instead.
    if (new.target === JobRegistry) {
      throw new Error('@deepseek-ai/dsh-jobs is the abstract job registry seam; load an implementation such as @deepseek-ai/dsh-jobs-local instead')
    }
    super(ctx, 'jobs')
    // Archive admission: the Workspace registry asks what still runs for a
    // Session before hiding it; owned jobs answer here for every implementation.
    installJobArchiveAdmission(ctx, this)
  }

  /** Lifecycle and output events, filtered per subscription. */
  abstract readonly events: JobEvents

  /**
   * Preflight access, validation, owner cleanup, and implementation-owned
   * admission before starting and atomically registering work. Any preflight
   * rejection leaves no job id or execution resource. A throwing starter
   * leaves nothing registered; after it returns, registration cannot fail.
   * @param spec - job identity, owner, output sources, and synchronous starter.
   * @returns the registry-issued `<kind>-<short-uuid>` id.
   */
  abstract start(spec: JobSpec): JobId

  /**
   * Register exact-owner admission. Providers without this capability refuse;
   * synchronous start must refuse this owner until joined detachment.
   * @param owner - exact live Agent, not only its Session id.
   * @param admission - trusted durable admission and resource-accounting port.
   * @returns effect-scoped disposer; pending or unjoined work keeps refusal active.
   */
  attachAdmission(owner: Agent, admission: JobAdmission): () => void {
    void owner; void admission
    throw new JobError('job admission is unsupported by this provider', 'JOB_ADMISSION_UNAVAILABLE')
  }

  /**
   * Reserve identity before awaited admission, then revalidate and invoke one
   * synchronous starter. Never retry after an unknown startup outcome.
   * @param spec - immutable registration inputs and deferred synchronous producer.
   * @param signal - cancellation checked after awaits and before starting work.
   * @returns the issued job id after admission and registration.
   */
  startAdmitted(spec: JobSpec, signal?: AbortSignal): Promise<JobId> {
    void spec; void signal
    return Promise.reject(new JobError('job admission is unsupported by this provider', 'JOB_ADMISSION_UNAVAILABLE'))
  }

  /**
   * Publish a retained completion through its exact original admission owner.
   * @param id - registry-issued job identity.
   * @param owner - original Agent object.
   * @param message - input with the preissued completion identity.
   * @param publish - synchronous insertion of the supplied immutable message.
   * @returns retained publication receipt, never model-consumption evidence.
   */
  publishCompletion(id: JobId, owner: Agent, message: UserMessage,
    publish: (canonicalMessage: UserMessage) => void): Promise<CompletionReceipt> {
    void id; void owner; void message; void publish
    return Promise.reject(new JobError('completion admission is unsupported', 'JOB_ADMISSION_UNAVAILABLE'))
  }

  /**
   * Register collection without waiting for the current tool to publish its result.
   * @param id - registry-issued job identity.
   * @param owner - original Agent object.
   * @param toolCall - actual current root tool call.
   * @returns a ticket joined by the registry, not by the tool body.
   */
  trackCollection(id: JobId, owner: Agent, toolCall: Readonly<JobToolCall>): CompletionTicket {
    void id; void owner; void toolCall
    throw new JobError('completion admission is unsupported', 'JOB_ADMISSION_UNAVAILABLE')
  }

  /**
   * List caller-owned and unowned jobs in registration order.
   * @param caller - reading session; omission sees only unowned jobs.
   * @returns fresh projections.
   */
  abstract list(caller?: SessionId): JobView[]

  /**
   * Project one job without changing its cursor. Throws for an unknown or
   * foreign job.
   * @param id - job to look up.
   * @param caller - reading session checked against the owner.
   * @returns a fresh projection.
   */
  abstract get(id: JobId, caller?: SessionId): JobView

  /**
   * Consume the ring from the model cursor and advance it to the current
   * total. After settlement the first read also carries the producer's
   * result. Throws for an unknown or foreign job.
   * @param id - job to read.
   * @param caller - reading session checked against the owner.
   * @returns the chunks since the cursor, the lossy flag, the result once, and the post-read projection.
   */
  abstract read(id: JobId, caller?: SessionId): JobRead

  /**
   * Read retained ring output without moving the model cursor. Resume with
   * a previous read's `next`; an offset inside a retained chunk returns the
   * whole chunk (its `at` may precede `from`). Throws for a negative or
   * non-integer offset, or an unknown or foreign job.
   * @param id - job to read.
   * @param from - absolute byte offset to read from (0 for the retained head).
   * @param caller - reading session checked against the owner.
   * @returns retained chunks overlapping `[from, total)`, the resume offset, and the lossy flag.
   */
  abstract readAt(id: JobId, from: number, caller?: SessionId): JobOutputRead

  /**
   * Request cancellation, then mark the job stopping. A producer throw
   * propagates without changing job state. A supplied reason is merged into
   * terminal `detail` when the job settles `killed`. Throws for an unknown
   * or foreign job.
   * @param id - job to cancel.
   * @param caller - killing session checked against the owner.
   * @param reason - cancellation reason forwarded verbatim to the producer.
   * @returns `requested` for live work, otherwise `already-finished`.
   */
  abstract kill(id: JobId, caller?: SessionId, reason?: string): 'requested' | 'already-finished'

  /**
   * Wait for settlement or timeout without cancelling the job. Caller abort
   * rejects only while the job is live; after settlement the terminal
   * projection wins. Rejects for an invalid timeout or an unknown or foreign
   * job.
   * @param id - job to wait for.
   * @param timeoutMs - positive finite wait bound in milliseconds.
   * @param caller - waiting session checked against the owner.
   * @param signal - optional cancellation of the wait itself.
   * @returns projection at settlement or timeout.
   */
  abstract wait(id: JobId, timeoutMs: number, caller?: SessionId, signal?: AbortSignal): Promise<JobView>

  /**
   * Promote an attached foreground job into the background roster and announce
   * `detached`. No-op when the job is already detached. Throws for an unknown
   * or foreign job.
   * @param id - job to detach.
   * @param caller - detaching session checked against the owner.
   */
  abstract detach(id: JobId, caller?: SessionId): void

  /**
   * Drop one settled job's record from the visible set and announce
   * `removed`. For a caller that collected the terminal state through its own
   * {@link wait} and never handed the id to the model, such as a shell tool's
   * foreground call. Throws for a job that is still live, unknown, or foreign.
   * @param id - settled job to drop.
   * @param caller - removing session checked against the owner.
   */
  abstract remove(id: JobId, caller?: SessionId): void

  /**
   * Attach an effect-scoped controller that can read and stop jobs. It serves the
   * owners its registering context's scope covers, and {@link start} refuses an
   * owner no attached controller serves.
   * @param name - diagnostic label; duplicate names remain independent.
   * @param completion - optional joined completion port required for managed owners.
   * @returns disposer that detaches this controller.
   */
  abstract attachController(name: string, completion?: JobCompletionController): () => void
}

/** Registry-issued identity captured before admission awaits. */
export interface JobAdmissionRequest {
  readonly id: JobId
  readonly owner: import('@deepseek-ai/dsh-agent').Agent
  readonly toolCall?: Readonly<JobToolCall>
  readonly signal?: AbortSignal
  /** Preissued completion input, retained before producer admission. */
  readonly completionMessageId: import('@deepseek-ai/dsh-session').UserMessage['id']
  /** Registry-owned controller join; admission and tool bodies must not await it. */
  readonly completion: CompletionTicket
}

/** Actual resource lifetime, independent of forced terminal registry projections. */
export interface JobExecution {
  readonly id: JobId
  /** Resolves only after raw producer completion, final pump drain and lifecycle recording; rejects on uncertain accounting. */
  readonly joined: Promise<JobOutcome>
  /** Signal the captured producer, including after a forced terminal projection. */
  cancel(reason?: string): void
}

/** Completion of the synchronous admission gate, not completion of the producer. */
export type JobAdmissionOutcome =
  | { readonly state: 'not-started' }
  | { readonly state: 'started'; readonly execution: JobExecution }
  | { readonly state: 'unknown'; readonly execution?: JobExecution }

/** One admission decision, usable only during the registry's synchronous dispatch call. */
export interface JobAdmissionPermit {
  /** Invoke the registry starter exactly once, synchronously, and return its exact id. */
  run(start: () => JobId): JobId
  /** Retain started work and join it even when dispatch threw after startup; must not throw. */
  complete(outcome: JobAdmissionOutcome): void
}

/** Exact-owner admission port; observers of registered jobs cannot substitute for it. */
export interface JobAdmission {
  /** Obtain durable authority before returning a one-use synchronous starter gate. */
  admit(request: JobAdmissionRequest): Promise<JobAdmissionPermit>
  /** Close admission on controller failure; retain unresolved evidence without appending or dispatching. */
  refuseCompletion(request: JobCompletionRequest): CompletionReceipt
  /** Publish the immutable preissued input at most once after current durable authority. */
  publishCompletion(request: JobCompletionRequest, message: import('@deepseek-ai/dsh-session').UserMessage,
    publish: (canonicalMessage: import('@deepseek-ai/dsh-session').UserMessage) => void): Promise<CompletionReceipt>
  /** Register exact collector identity without awaiting the tool's future result. */
  trackCollection(request: JobCompletionRequest, toolCall: Readonly<JobToolCall>): CompletionTicket
}

/** Exact retained owner and preissued completion identity. */
export interface JobCompletionRequest {
  readonly id: JobId
  readonly owner: import('@deepseek-ai/dsh-agent').Agent
  readonly completionMessageId: import('@deepseek-ai/dsh-session').UserMessage['id']
}

/** Owning publication/accounting evidence; never a claim of model consumption. */
export type CompletionReceipt =
  | { readonly state: 'durable'
    readonly id: JobId
    readonly completionMessageId: import('@deepseek-ai/dsh-session').UserMessage['id']
    readonly disposition: 'published' | 'collected' | 'canceled'
    readonly evidenceSeq: import('@deepseek-ai/dsh-session').SessionSeq
    readonly throughSeq: import('@deepseek-ai/dsh-session').SessionSeq }
  | { readonly state: 'ordinary'
    readonly id: JobId
    readonly completionMessageId: import('@deepseek-ai/dsh-session').UserMessage['id']
    readonly disposition: 'published' | 'suppressed' }
  | { readonly state: 'unresolved'
    readonly id: JobId
    readonly completionMessageId: import('@deepseek-ai/dsh-session').UserMessage['id'] }

/**
 * Nonblocking collection or controller-join registration. Tool bodies must not
 * await their own result; admission callers join the controller ticket only
 * after raw work and its decision, including exact retained receipt validation.
 */
export interface CompletionTicket {
  readonly receipt: Promise<CompletionReceipt>
}

/** Direct joined controller port, separate from contained event observers. */
export interface JobCompletionController {
  /** Capture a completion synchronously and return its independently joined decision. */
  enqueue(request: JobCompletionRequest & { readonly job: JobView; readonly cause: JobSettleCause }): Promise<CompletionReceipt>
  /** Close admission and join every captured completion. */
  close(): Promise<void>
}

export default JobRegistry
