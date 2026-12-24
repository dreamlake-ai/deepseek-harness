---
description: "Bounded managed-command accounting, permits, and causal recovery for runtime integrators."
kind: "package-library"
---

# @deepseek-ai/dsh-managed-command

English | [中文](README.zh.md)

## Summary

Track bounded commands, permits, and completion evidence for a root Agent in an explicit composition. Use `ManagedCommandRoot` with a journal, or attach the exact Agent and owning writer after normal restoration. Unresolved history refuses a new command. This library enables no runtime profile and cannot certify untracked descendants.

## Table of Contents

- [Use this package](#use-this-package)
- [Recover exact records](#recover-exact-records)
- [Owning persistence](#owning-persistence)
- [Create the root journal](#create-the-root-journal)
- [Attach a foreground Agent](#attach-a-foreground-agent)
- [Model Experience](#model-experience)
- [Known Limitations and Deferred Work](#known-limitations-and-deferred-work)
- [Dev Note](#dev-note)

## Use this package

`ManagedCommandRoot` admits one command root with an exact deadline. Operations and attributed turns keep it open; a successor must be admitted before its parent settles. Effects require one-use permits from the external authority. A successful cut requires settled operations, ended turns, and a successful durable flush. Failed or missing evidence remains unresolved; abandonment records diagnostics without granting a new execution right.

The fixed limits are 2,048 admitted operations, 256 attributed turns, 64 outstanding permits, 8,192 ledger records, and 4 MiB of encoded evidence per command. Permit waits stop after five seconds or the remaining command deadline, whichever is earlier. Overflow closes admission and aborts managed work without certifying completion.

## Recover exact records

`createPriorCommandRecovery()` accepts trusted decoded records incrementally. `createEncodedPriorCommandRecovery()` instead accepts complete raw UTF-8 entries, accounts their bytes before parsing, and validates the required closed `managed-command/record` envelope. Both use the same reducer as the batch helpers. Call `finish()` only at the validated end of input; an open command between entries is not an end-of-file result. Stop pulling immediately when an acceptance returns `done: true`. A verified cut permits the next command's counters to reset; an unresolved command never does.

The encoded reader requires exactly `{type, seq, time, data}` followed by LF, strictly increasing root sequence numbers, and `cut.throughSeq` immediately before the cut entry. Ordinary root events may occupy gaps. A persistence iterator must enforce its own physical and all-row scan limits before forwarding managed rows. The required discriminator is registered in the current V4 catalog. Older builds refuse it as an unknown required event; it is not ignorable and does not require a new physical format version. Producer permit hooks remain a separate integration obligation.

## Owning persistence

[Session persistence](../../session/session-persistence/README.md) exposes optional exact-writer acknowledgement and bounded original rows. Exhaust its iterator before treating replay as complete, or return it when unresolved evidence stops recovery. A yielded row alone does not certify the unread suffix. The conservative JSONL scan refuses source changes, including concurrent appends; obtain a new owning acknowledgement and begin a fresh scan after writes settle.

## Create the root journal

After normal persisted-data restoration and SessionStore preparation, flush the ordinary detached suffix, enter and announce the exact Session. With no running Agent admitting work, call `await createSessionCommandJournal(session, persistence, { signal })`. A `ready` result contains the recovered prior state and its `journal`; pass both to `ManagedCommandRoot`. An `unresolved` result contains no journal, including after an abandonment record. Missing recovery support, malformed history, cancellation or changed ownership refuses. This adapter neither materializes nor repairs storage. Normal full-history restoration still precedes the bounded managed scan and is not covered by that scan's memory bound.

The adapter uses the owning writer's original bytes and the same incremental reducer. Only an exhausted, unchanged scan can return ready; an unresolved prefix returns and joins the iterator without scanning its tail. `encodedBytes` prepares one immutable event, then `append` consumes that exact candidate once. Measuring twice, passing another record, or changing sequence or attachment refuses without a managed append. `flush` succeeds only after the same writer acknowledges the exact captured end and the Session remains unchanged. Pending or failed evidence cannot certify a cut. Cancellation applies to recovery and later journal operations.

Only this root Session participates. Foreign Session references and child activations refuse; fork ancestry does not itself enroll a child writer. The adapter assumes cooperative ownership of the existing writer and lease, with a finite race after final checks. A cut certifies tracked root operations, not untracked producers, detached descendants, whole-runtime quiescence or permission to release a writer that still has untracked work. Public command endpoints and producer admission must enforce those additional obligations before effects.

## Attach a foreground Agent

`await attachManagedAgentRoot(ctx, agent, { clock, authority, assertCurrent, signal })` attaches to the exact registered root Agent and Session after normal full restoration and writer announcement. Attachment reserves true idle with `runMaintenance`; a busy Agent, nonempty inbox, missing writer or unresolved history refuses. The trusted host supplies a synchronous `assertCurrent` fence and a permit authority; neither has a default. Abort during recovery joins the reader. After attachment, the signal stops admission and owned effects while a separate journal signal remains available for accounting until disposal joins.

Call `handle.open(request, message)` with the exact opening message ID and deadline. The handle snapshots the message before delivery. Duplicate/conflicting requests never redeliver. It exposes only the command reference and joined result, not raw ledger admission or settlement. `answerPermit` accepts an exact one-use answer; `stop` names the complete command reference. `observe` requires current ownership. Await `dispose()` before releasing the Agent or its host: disposal closes admission, joins an overlapping open, the actual Agent driver, cancellation and guard disposers, and only then removes listeners. A cooperative callback that never settles can prevent that join; no timeout discards its ownership.

Every managed model or tool admission requires the current Agent, Session, initiating Agent, exact attributed turn, and an exact owning durability acknowledgement before requesting a permit. Tools additionally require an open root `tool/call` identity; nested dispatch inherits that root call. The final synchronous starter rechecks those identities and authority, consumes the permit and returns the effect's exact value. Unmanaged Agents remain ordinary. Agentless calls in this dedicated host refuse because they have no attributed root.

Publication observers only capture immutable facts. They never append ledger records while the Session is publishing. The FIFO admits at most 8,192 queued facts and 4 MiB of queued encoded facts; each command also permits at most 2,048 root tool-call publications. Overflow or unexplained input poisons the attachment and aborts effects instead of relying on contained observer exceptions as a veto. Drain and exact driver/disposer/inbox checks precede settlement; both cut acknowledgements recheck current authority. Concurrent changes during an acknowledgement refuse rather than silently retrying admission.

### Root jobs and completion inputs

When `ctx.jobs` is present, attachment requires its exact-Agent admission capability; a composed older provider refuses. A host without jobs remains foreground-only. The managed service owns that registration and refuses a later provider replacement. Job producers must call `startAdmitted` with the exact owner and creating tool call. Each job gets a separate ledger operation, owning acknowledgement and one-use job permit. Synchronous `start` cannot bypass this registration. Queued and in-flight work stays owned across cancellation, permission refusal and startup errors.

The tools batch reserves a root result message ID before dispatch. Capture-only observation grants no authority: the managed service verifies the exact call and reserves each job's successor delivery before its owning acknowledgement and job permit. The final `tool/result`, including a live recovery error, must commit with that same identity. The command waits for the actual raw producer, final pump drain and owning acknowledgement of that Session before settling the delivery and selecting a cut. This records tool completion, not a claim that arbitrary tool output faithfully describes the job.

Stop closes admission immediately. It can settle a pre-admitted result delivery only after the exact result commits and the raw work joins; it does not invent a message ID or reopen admission. Missing or conflicting publication, failed acknowledgement, uncertain cancellation, output/recording loss or a startup throw after possible effects keeps the command unresolved. Crash restoration without a verified managed cut cannot reconstruct the lost live reservation. A callback that never joins continues to hold disposal.

A job admits its result and notice successors before the job permit. The joined controller publishes only the preissued immutable input through a local one-use current-authority check; this is not a new external permit effect. Each later model/tool dispatch still needs its ordinary managed permit. The opening input, exact preissued notices, admitted goal rounds and goal wrap-up inputs can anchor turns. The service retains each input through its actual user-message publication and turn end, even when several inputs share a turn.

Notice receipts acknowledge exact owning events and may cover a prefix while unrelated later events are being written; final cut still requires stable complete accounting. Collection tickets cannot block the tool whose result they need. Failed collection and unknown insertion remain unresolved without a fresh message ID or resend. Stop can settle an unused notice only after its publisher was never entered and the exact input is absent; inserted inputs need cancellation or claimed-turn evidence. A wake reaching turn start after admission closed stays unresolved when attribution is unavailable. Raw jobs, notice tickets, driver transitions and guard disposal all join before a cut; idle status alone is insufficient.

Root goal integration retains exact revision operations, the registered scheduler and immutable round/wrap-up deliveries. A successor revision is admitted before its predecessor settles. Session publication observers only capture facts; durable ledger writes and acknowledgements occur afterward. Armed goals keep completion open through actual scheduler tasks, and every subsequent model/tool effect still needs a current permit. Stop disarms and closes admission before joining raw checkpoints, queued publications and attributed turns. A failed append, lost publication return, unknown input or rejected acknowledgement remains unresolved. Restored goals stay disarmed until a new attributed resume; goals do not enlarge command limits.

## Model Experience

Indirectly, through the ordinary loop and `tool-jobs`, which render the exact inputs and results this library accounts for.

#### KV Cache effect

Managed ledger rows add no model-visible content and do not rewrite an existing prompt prefix. The loop and notice controller retain ownership of ordinary input/result selection and ordering.

## Known Limitations and Deferred Work

- This attachment composes foreground model/tool dispatch, admitted root jobs and their completion inputs. Shell/terminal producers and root goals participate; child producers remain unintegrated. A production host must integrate those producers before advertising general managed commands; removing tools is not a substitute. No public controller or runtime profile installs this attachment. It does not qualify an installed runtime or enforce descendant containment.

- A cut certifies that tracked work ended, including failed or stopped work; it is not a successful-answer or zero-effect receipt. Failure after prompt delivery or an effect starter remains possible-effect evidence. A stopped turn whose attribution never became durable remains unresolved conservatively. Poisoned ownership cannot open a successor. A later attachment requires normal close/restore, not scanning a live-written prefix. The existing writer is cooperatively owned; the final synchronous checks leave a finite race and cannot police malicious same-process plugins or detached work.

<a id="dev-note"></a>
### Dev Note

<details>
<summary>Working context for maintainers</summary>

None.

</details>
