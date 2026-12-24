/** Bounded current-format rows for an already acknowledged owning JSONL writer. */
import { open, stat } from 'node:fs/promises'
import { Readable, addAbortSignal } from 'node:stream'
import { finished } from 'node:stream/promises'
import { scheduler } from 'node:timers/promises'
import { constants, createZstdDecompress } from 'node:zlib'
import { SessionFormatError, type SessionFormatArtifactDecoder, type SessionFormatMigrationContext } from '@deepseek-ai/dsh-session-format'
import { validateStoredEvents } from '@deepseek-ai/dsh-session-persistence'
import { sessionFormatCatalog } from '@deepseek-ai/dsh-session-format-catalog'
import { releasedV4SessionFormatCodec, assertReleasedV4Header, assertV4RowAdmission } from '@deepseek-ai/dsh-session-format-v3-to-v4'
import { KNOWN_SESSION_EVENT_TYPES, type SessionEvent, type SessionHeader, type SessionId } from '@deepseek-ai/dsh-session'

const CHUNK = 16 * 1024
const PHYSICAL_LIMIT = 64 * 1024 * 1024
const PLAIN_LIMIT = 4 * 1024 * 1024
const ROW_LIMIT = 8192
const HEADER_LIMIT = 64 * 1024
const FRAME_LIMIT = 65536

function invalid(reason: string): SessionFormatError {
  return new SessionFormatError(`bounded durable replay refused: ${reason}`)
}

/** Streaming frame structure counter; compressed payload bytes are never retained. */
class FrameCounter {
  private phase: 'header' | 'extra' | 'block' | 'payload' | 'checksum' = 'header'
  private scratch = Buffer.alloc(18)
  private have = 0
  private need = 5
  private skip = 0
  private last = false
  private checksum = false
  private descriptor = 0
  private count = 0

  push(bytes: Buffer): void {
    let offset = 0
    while (offset < bytes.length) {
      if (this.skip > 0) {
        const used = Math.min(this.skip, bytes.length - offset)
        this.skip -= used
        offset += used
        if (this.skip > 0) continue
        this.afterSkip()
        continue
      }
      const used = Math.min(this.need - this.have, bytes.length - offset)
      bytes.copy(this.scratch, this.have, offset, offset + used)
      this.have += used
      offset += used
      if (this.have !== this.need) continue
      this.have = 0
      if (this.phase === 'header') {
        if (this.scratch.readUInt32LE(0) !== 0xFD2FB528) throw invalid('compressed frame magic')
        // oxlint-disable-next-line typescript/no-non-null-assertion -- the complete five-byte frame header is buffered above
        this.descriptor = this.scratch[4]!
        if ((this.descriptor & 0x18) !== 0) throw invalid('compressed frame flags')
        this.checksum = (this.descriptor & 4) !== 0
        const single = (this.descriptor & 32) !== 0
        const flag = this.descriptor >>> 6
        const dictionary = this.descriptor & 3
        const emptyFlagSize = single ? 1 : 0
        const contentSize = flag === 0 ? emptyFlagSize : 1 << flag
        this.need = (single ? 0 : 1) + (dictionary === 3 ? 4 : dictionary) + contentSize
        this.phase = 'extra'
        if (this.need === 0) this.block()
      } else if (this.phase === 'extra') {
        const flag = this.descriptor >>> 6
        const single = (this.descriptor & 32) !== 0
        const emptyFlagSize = single ? 1 : 0
        const sizeBytes = flag === 0 ? emptyFlagSize : 1 << flag
        if (sizeBytes > 0) {
          const at = this.need - sizeBytes
          const offset = flag === 1 ? 256 : 0
          const size = sizeBytes === 8
            ? this.scratch.readBigUInt64LE(at)
            : BigInt(this.scratch.readUIntLE(at, sizeBytes) + offset)
          if (size > BigInt(PLAIN_LIMIT)) throw invalid('declared frame content exceeds plaintext limit')
        }
        this.block()
      } else if (this.phase === 'block') {
        const header = this.scratch.readUIntLE(0, 3)
        const type = (header >>> 1) & 3
        if (type === 3) throw invalid('compressed block type')
        this.last = (header & 1) !== 0
        this.skip = type === 1 ? 1 : header >>> 3
        this.phase = 'payload'
        if (this.skip === 0) this.afterSkip()
      }
    }
  }

  finish(): void {
    if (this.phase !== 'header' || this.have !== 0) throw invalid('truncated compressed frame')
  }

  private block(): void { this.phase = 'block'; this.need = 3 }
  private afterSkip(): void {
    if (this.phase === 'payload' && !this.last) { this.block(); return }
    if (this.phase === 'payload' && this.checksum) { this.phase = 'checksum'; this.skip = 4; return }
    if (++this.count > FRAME_LIMIT) throw invalid('compressed frame limit')
    this.phase = 'header'; this.need = 5
  }
}

function supportedZstdNode(): boolean {
  const [major = 0, minor = 0, patch = 0] = process.versions.node.split('.').map(Number)
  return major === 24
    ? minor > 22 || (minor === 22 && patch >= 3)
    : major > 26 || (major === 26 && (minor > 13 || (minor === 13 && patch >= 1)))
}

/**
 * Yield original physical event rows through a fixed acknowledged sequence.
 * All bytes, including headers and ordinary/inherited rows, count before decoding.
 * The artifact must remain unchanged until exhaustion; early return closes all owned resources.
 * This validates current row framing and event-local data, not complete history relationships.
 * @param path - current-generation artifact selected by its owning writer.
 * @param id - exact Session identity required in its header.
 * @param through - last sequence covered by the prior durable acknowledgement.
 * @param signal - cancellation checked between bounded reads and rows.
 * @returns an iterator of independently owned original UTF-8 rows including LF.
 */
export async function* readDurableEntries(path: string, id: SessionId, through: number, signal?: AbortSignal): AsyncGenerator<Uint8Array> {
  signal?.throwIfAborted()
  const compressed = path.endsWith('.zstd')
  if (compressed && !supportedZstdNode()) throw invalid('unsupported Node zstd runtime')
  const handle = await open(path, 'r')
  let source: Readable | undefined
  let decoder: ReturnType<typeof createZstdDecompress> | undefined
  let sourceDone: Promise<void> | undefined
  let decoderDone: Promise<void> | undefined
  try {
    const cut = await handle.stat()
    if (!cut.isFile() || cut.size > PHYSICAL_LIMIT) throw invalid('physical byte limit or non-file source')
    const same = (current: typeof cut) => current.dev === cut.dev && current.ino === cut.ino
      && current.size === cut.size && current.mtimeMs === cut.mtimeMs && current.ctimeMs === cut.ctimeMs
    if (!same(await stat(path))) throw invalid('source changed')
    const frames = new FrameCounter()
    async function* physical(): AsyncGenerator<Buffer> {
      let offset = 0
      while (offset < cut.size) {
        signal?.throwIfAborted()
        const bytes = Buffer.allocUnsafe(Math.min(CHUNK, cut.size - offset))
        const read = await handle.read({ buffer: bytes, offset: 0, length: bytes.length, position: offset })
        signal?.throwIfAborted()
        if (read.bytesRead === 0) throw invalid('source truncated')
        offset += read.bytesRead
        const chunk = bytes.subarray(0, read.bytesRead)
        if (compressed) frames.push(chunk)
        yield chunk
      }
      if (compressed) frames.finish()
    }
    source = Readable.from(physical(), { objectMode: false, highWaterMark: CHUNK, signal })
    sourceDone = finished(source); sourceDone.catch(() => undefined)
    let chunks: AsyncIterable<unknown> = source
    if (compressed) {
      decoder = createZstdDecompress({ chunkSize: CHUNK, params: { [constants.ZSTD_d_windowLogMax]: 22 } })
      if (signal !== undefined) addAbortSignal(signal, decoder)
      decoderDone = finished(decoder); decoderDone.catch(() => undefined)
      source.on('error', error => decoder?.destroy(error))
      source.pipe(decoder)
      chunks = decoder
    }
    let total = 0, rows = 0, lastSeq = -1
    let pending: Buffer[] = [], pendingBytes = 0
    let format: SessionFormatArtifactDecoder | undefined
    let logicalHeader: SessionHeader | undefined
    const utf8 = new TextDecoder('utf-8', { fatal: true })
    const context: SessionFormatMigrationContext = {
      emitEvent(event) {
        if (!KNOWN_SESSION_EVENT_TYPES.has(event.type) && event['ignorable'] !== true) throw invalid('unknown required event')
        if (logicalHeader === undefined) throw invalid('missing header')
        validateStoredEvents(logicalHeader, [event as SessionEvent])
        lastSeq = event.seq
      },
      emitRun() { throw invalid('unexpected compact current-format run') },
    }
    for await (const value of chunks) {
      signal?.throwIfAborted()
      if (!Buffer.isBuffer(value)) throw invalid('non-byte decoder output')
      total += value.byteLength
      if (total > PLAIN_LIMIT) throw invalid('all-row plaintext byte limit')
      let start = 0
      for (;;) {
        const lf = value.indexOf(10, start)
        const end = lf === -1 ? value.length : lf + 1
        if (end > start) { pending.push(value.subarray(start, end)); pendingBytes += end - start }
        if (format === undefined && pendingBytes > HEADER_LIMIT) throw invalid('header byte limit')
        if (lf === -1) break
        if (++rows > ROW_LIMIT) throw invalid('row limit')
        const row = Buffer.concat(pending, pendingBytes)
        pending = []; pendingBytes = 0
        let parsed: unknown
        try { parsed = JSON.parse(utf8.decode(row.subarray(0, -1))) }
        catch (_invalidJson) { throw invalid('invalid UTF-8 or JSON row') }
        if (format === undefined) {
          const header = sessionFormatCatalog.readHeader(parsed)
          if (header.status !== 'current' || header.header.id !== id) throw invalid('current header identity')
          assertReleasedV4Header(header.header)
          logicalHeader = { ...header.header, id } as SessionHeader
          format = releasedV4SessionFormatCodec.createDecoder(parsed, 'strict')
        } else {
          assertV4RowAdmission(parsed, KNOWN_SESSION_EVENT_TYPES)
          format.decodeRow(parsed, context)
          if (lastSeq <= through) yield new Uint8Array(row)
        }
        start = end
        if ((rows & 63) === 0) { await scheduler.yield(); signal?.throwIfAborted() }
      }
    }
    if (pendingBytes !== 0 || format === undefined || lastSeq < through) throw invalid('incomplete acknowledged cut')
    format.finish(context)
    signal?.throwIfAborted()
    if (!same(await handle.stat()) || !same(await stat(path))) throw invalid('source changed')
    signal?.throwIfAborted()
  } finally {
    decoder?.destroy()
    source?.destroy()
    await Promise.allSettled([sourceDone, decoderDone].filter(value => value !== undefined))
    await handle.close()
  }
}
