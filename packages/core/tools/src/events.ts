/** Tool contribution changes and shared execution policy events. @module */
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { Session, SessionSeq } from '@deepseek-ai/dsh-session'
import type { MessageId, ToolCallId } from '@deepseek-ai/dsh-llm'
import type { DispatchGuard } from '@deepseek-ai/dsh-llm'
import type { Scoped } from '@deepseek-ai/dsh-scope'
import type { ToolExecution, ToolDispatchExecution, ToolExecutionResult, PreToolDecision, PostToolDecision } from './contracts.ts'
import type { ToolsService } from './index.ts'

declare module '@deepseek-ai/cordis' {
  interface Events {
    /**
     * Observe a logged root call's reserved result identity before policy or dispatch.
     * Capture synchronously; this notification grants no authority and is not a commit.
     * Observer failures are contained. Effect owners must check their captured identity
     * again at final admission; asynchronous observation cannot authorize a starter.
     * @param reservation - frozen identity with the exact owning Agent, Session and call event.
     * @mode emit
     */
    'tools/result-reserved'(
      this: Scoped<ToolsService>,
      reservation: Readonly<
        { agent: Agent; session: Session; turn: number; step: number; callId: ToolCallId; callSeq: SessionSeq; messageId: MessageId }
      >,
    ): undefined

    /**
     * Allow, deny, cancel, or ask before dispatch. `next()` delegates to allow;
     * `cancel` selects the canonical pre-dispatch cancellation result, and missing
     * approval support turns `ask` into denial. Async gates must observe
     * `exec.signal`; the registry rechecks cancellation after they settle but
     * never abandons their promise.
     * Scope-filtered dispatch (`@deepseek-ai/dsh-scope`): agent-scoped listeners receive only that agent's calls.
     * @param exec - the pending call (name, parsed arguments, caller agent).
     * @mode waterfall
     */
    'tools/pre-execute'(this: Scoped<ToolsService>, exec: ToolExecution, next: () => Promise<PreToolDecision>): Promise<PreToolDecision>
    /**
     * Around-dispatch waterfall for timeout, retry, or metrics. `next()` returns
     * a normalized result; wrappers may change only `exec.signal`, while call
     * identity remains immutable. The registry re-fuses the original caller
     * signal before the body, so replacement cannot detach caller cancellation;
     * wrappers must still restore their signal and reach quiescence.
     * Scope-filtered dispatch (`@deepseek-ai/dsh-scope`): agent-scoped listeners receive only that agent's calls.
     * @param exec - the allowed call about to dispatch (name, parsed arguments, caller agent, signal).
     * @mode waterfall
     */
    'tools/execute'(this: Scoped<ToolsService>, exec: ToolDispatchExecution, next: () => Promise<ToolExecutionResult>): Promise<ToolExecutionResult>
    /**
     * Collect final guards after around-dispatch wrappers and before the tool body.
     * Every listener joins; final guards must invoke their starter synchronously once.
     * Started bodies join before guard disposal, including when a guard throws afterward.
     * Scope-filtered by the calling Agent, like tools/execute.
     * @param exec - exact invocation with original caller cancellation retained.
     * @param install - registers a guard only while listener collection is open.
     * @mode parallel
     */
    'tools/dispatch-admission'(this: Scoped<ToolsService>, exec: ToolDispatchExecution, install: (guard: DispatchGuard) => void): void | Promise<void>
    /**
     * Accept, replace, enrich, or block a normalized dispatch result. `next()`
     * accepts it unchanged; thrown tools still reach this waterfall as errors. Async
     * listeners must observe `exec.signal`; after they settle, caller
     * cancellation replaces only a successful accepted outcome with the code
     * selected by whether the tool body was invoked.
     * Scope-filtered dispatch (`@deepseek-ai/dsh-scope`): agent-scoped listeners receive only that agent's calls.
     * @param exec - the call that just ran (name, parsed arguments, caller agent).
     * @param result - the dispatch outcome a listener may accept, replace, or block.
     * @mode waterfall
     */
    'tools/post-execute'(this: Scoped<ToolsService>, exec: ToolExecution, result: Readonly<ToolExecutionResult>, next: () => Promise<PostToolDecision>): Promise<PostToolDecision>
    /**
     * Observe the frozen, lossless-JSON final outcome. Listener failures are contained.
     * Scope-filtered dispatch (`@deepseek-ai/dsh-scope`): keyed by `exec.agent`.
     * @param exec - the execution object that traversed the pipeline.
     * @param result - a deep-frozen snapshot of the final returned result.
     * @mode emit
     */
    'tools/result'(this: Scoped<ToolsService>, exec: Readonly<ToolExecution>, result: Readonly<ToolExecutionResult>): undefined
    /**
     * A tool was registered or unregistered, a registry inclusion changed, a
     * scoped restriction changed, or a root registry was selected or unloaded.
     * Entries an included registry adds or removes later do not emit this
     * event. When `ctx.tools` emits it for a registration, inclusion,
     * restriction, or root selection, every listener runs; the listener
     * failures are rethrown together as an `AggregateError`, which fails that
     * contribution, undoes it, and emits this event again; a removal is not
     * undone. Another producer may handle a listener failure differently,
     * for example by logging it. Unfiltered
     * registry notification: scoped listeners receive changes from every scope
     * because a global contribution can affect every agent's next assembly.
     * @mode emit
     */
    'tools/change'(): void
  }
}
