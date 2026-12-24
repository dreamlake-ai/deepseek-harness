/**
 * Durability view of one live Session's owning writer, returned by
 * `SessionPersistence.durableLog`. It encodes and acknowledges through the
 * writer that already stores the Session's published events; it never writes
 * events itself and never reads the stored log back.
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
}
