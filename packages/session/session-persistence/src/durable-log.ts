/**
 * Durability view of one live Session's owning writer, returned by
 * `SessionPersistence.durableLog`. It encodes and acknowledges through the
 * writer that already stores the Session's published events; it never writes
 * events itself. Bounded reads distinguish a previously acknowledged artifact from
 * a stable restored prefix that has not yet published live events.
 * @module @deepseek-ai/dsh-session-persistence/durable-log
 */

import type { SessionEvent, SessionSeq } from '@deepseek-ai/dsh-session'

/** Evidence that one Session's live-routed events reached durable storage. */
export interface SessionDurableAck {
  /** First seq of the unbroken range routed live from this Session object to its writer. */
  readonly liveFromSeq: SessionSeq
  /** The exact committed event object at the durable end of that range. */
  readonly through: SessionEvent
}

/** Encoding and durability acknowledgement bound to one Session object and its owning writer. */
export interface SessionDurableLog {
  /**
   * Encode one event exactly as the owning writer stores it, before any
   * physical compression.
   * @param event - a committed or prepared current-format event.
   * @returns the stored row's bytes, including its line terminator.
   * @throws {SessionDurableLogError} when the writer is closing or no longer serves only this Session object.
   */
  encodedEntry(event: SessionEvent): Uint8Array
  /**
   * Store every event this Session had committed when the call started, then
   * report the durable range. Events committed later need another call.
   * @returns the durable live-routed range, ending at the Session's last event at the call.
   * @throws {SessionDurableLogError} when the writer is closing, serves another
   *   Session object, or did not receive an unbroken range ending at the Session's last event.
   * @throws the writer's own failure, unchanged, when a pending write or fsync fails.
   */
  acknowledge(): Promise<SessionDurableAck>
  /**
   * Read original current-format rows through the last successful acknowledgement.
   * This optional operation never flushes, repairs, or advances work. JSONL refuses
   * changed sources and scans exceeding 4 MiB plaintext (all rows), 64 MiB physical
   * bytes, 8,192 rows, a 64 KiB header, or 65,536 compressed frames.
   * Consumers must exhaust the iterator for complete validation or return it to
   * close resources; yielded rows alone do not certify a complete replay.
   * @param options - optional cancellation of the owned read and decoder.
   * @returns independently owned raw UTF-8 rows including LF, without the header.
   */
  entries?(options?: { readonly signal?: AbortSignal }): AsyncIterable<Uint8Array>
  /**
   * Read an already materialized owning prefix before any live acknowledgement.
   * The caller must first complete normal Session restoration and announcement.
   * This optional operation neither flushes, repairs, materializes nor admits work.
   * JSONL requires the exact Session sequence to equal its persisted cursor, with
   * no pending or rejected mutation, buffered drain, or unresolved physical tail.
   * It uses the same bounded reader as `entries`; any owner, sequence, mutation or
   * source change refuses completion. Earlier yielded rows confer no effect authority.
   * @param options - optional cancellation of the owned read and decoder.
   * @returns independently owned original UTF-8 rows including LF, without the header.
   */
  recoveryEntries?(options?: { readonly signal?: AbortSignal }): AsyncIterable<Uint8Array>
}
