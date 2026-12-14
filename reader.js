/**
 * Read the tail of a current-format JSONL/Zstandard session log without
 * decompressing the whole file.
 *
 * The log is a concatenation of independent Zstandard frames. A frame that
 * starts with the Zstandard magic number and decompresses to valid JSONL
 * event records is treated as a boundary. Frames are loaded backwards in
 * bounded windows; events already loaded are kept in memory.
 */

import fs from 'node:fs'
import zlib from 'node:zlib'

const ZSTD_MAGIC = Buffer.from([0x28, 0xB5, 0x2F, 0xFD])
const FIRST_WINDOW_BYTES = 256 * 1024

function magicPositions(buffer) {
  const positions = []
  let at = buffer.indexOf(ZSTD_MAGIC)
  while (at !== -1) {
    positions.push(at)
    at = buffer.indexOf(ZSTD_MAGIC, at + ZSTD_MAGIC.length)
  }
  return positions
}

/**
 * Decompress one candidate tail and return its event records.
 * @param {Buffer} compressed - bytes starting at a candidate frame boundary.
 * @returns {Array<object> | undefined} contiguous events, or undefined when
 *   the candidate did not decode to JSONL event records.
 */
function decodeEvents(compressed) {
  let text
  try {
    text = zlib.zstdDecompressSync(compressed).toString('utf8')
  } catch {
    return undefined
  }
  if (text.length === 0) return []
  const events = []
  for (const raw of text.split('\n')) {
    const line = raw.trim()
    if (line.length === 0) continue
    let parsed
    try {
      parsed = JSON.parse(line)
    } catch {
      return undefined
    }
    if (parsed === null || typeof parsed !== 'object') return undefined
    if (typeof parsed.type === 'string' && typeof parsed.seq === 'number') {
      events.push(parsed)
    }
    // The first frame carries the Session header and has no event envelope.
  }
  for (let index = 1; index < events.length; index++) {
    if (events[index].seq !== events[index - 1].seq + 1) return undefined
  }
  return events
}

function readRange(filePath, start, end) {
  const length = end - start
  if (length <= 0) return Buffer.alloc(0)
  const fd = fs.openSync(filePath, 'r')
  try {
    const buffer = Buffer.allocUnsafe(length)
    let offset = 0
    while (offset < length) {
      const read = fs.readSync(fd, buffer, offset, length - offset, start + offset)
      if (read <= 0) break
      offset += read
    }
    if (offset !== length) throw new Error('short read while reading session log')
    return buffer
  } finally {
    fs.closeSync(fd)
  }
}

export class TailLog {
  /**
   * @param {string} filePath - materialized current-format .zstd log.
   * @param {string} revision - persistence revision the caller observed.
   * @param {number | undefined} expectedSize - byte size from that observation.
   */
  constructor(filePath, revision, expectedSize) {
    this.filePath = filePath
    this.revision = revision
    this.expectedSize = expectedSize
    this.size = 0
    /** @type {Array<object>} */
    this.events = []
    this.startSeq = 0
    this.endSeq = -1
    this.compressedStart = 0
    this.initialized = false
  }

  init() {
    const size = fs.statSync(this.filePath).size
    if (this.expectedSize !== undefined && size !== this.expectedSize) {
      throw new Error(`session log size changed (${size} != ${this.expectedSize})`)
    }
    this.size = size
    const found = this.findBoundaryBefore(size, undefined)
    if (found === undefined) throw new Error('no readable event frame found at the log end')
    this.installSlice(found)
    const after = fs.statSync(this.filePath).size
    if (after !== size) throw new Error('session log changed while reading its tail')
    this.initialized = true
    return this
  }

  /**
   * Find the earliest readable frame boundary in a bounded window before an
   * offset. When `expectedEndSeq` is supplied, the decoded slice must end at
   * that event.
   * @param {number} endOffset - exclusive byte offset known to be a boundary.
   * @param {number | undefined} expectedEndSeq - required last event seq.
   * @returns {{ offset: number, events: Array<object> } | undefined}
   */
  findBoundaryBefore(endOffset, expectedEndSeq) {
    let window = FIRST_WINDOW_BYTES
    for (;;) {
      const floor = Math.max(0, endOffset - window)
      const buffer = readRange(this.filePath, floor, endOffset)
      for (const relative of magicPositions(buffer)) {
        const events = decodeEvents(buffer.subarray(relative))
        if (events === undefined || events.length === 0) continue
        if (expectedEndSeq !== undefined && events[events.length - 1].seq !== expectedEndSeq) continue
        return { offset: floor + relative, events }
      }
      if (floor === 0) return undefined
      window *= 2
    }
  }

  installSlice(slice) {
    this.events = slice.events
    this.startSeq = slice.events[0].seq
    this.endSeq = slice.events[slice.events.length - 1].seq
    this.compressedStart = slice.offset
  }

  /** Load earlier frames until `index` is available. */
  ensureIndex(index) {
    while (index < this.startSeq && this.startSeq > 0) {
      const found = this.findBoundaryBefore(this.compressedStart, this.startSeq - 1)
      if (found === undefined) throw new Error(`cannot locate events before seq ${this.startSeq}`)
      if (found.events[found.events.length - 1].seq !== this.startSeq - 1) {
        throw new Error('earlier session frame is not contiguous')
      }
      this.events = [...found.events, ...this.events]
      this.startSeq = found.events[0].seq
      this.compressedStart = found.offset
    }
  }

  get(index) {
    if (!Number.isInteger(index) || index < 0 || index > this.endSeq) return undefined
    this.ensureIndex(index)
    return this.events[index - this.startSeq]
  }

  slice(start, end) {
    if (end <= start) return []
    if (start < 0) start = 0
    if (end > this.length) end = this.length
    this.ensureIndex(start)
    return this.events.slice(start - this.startSeq, end - this.startSeq)
  }

  get length() {
    return this.endSeq + 1
  }

  materialize() {
    this.ensureIndex(0)
    return this.events.slice()
  }
}

/**
 * Present a TailLog as a frozen-like readonly array for SessionObservation.
 * Only the operations used by pagination are cheap; broader array reads
 * materialize the remaining log explicitly.
 */
export function lazyEvents(log) {
  const target = []
  return new Proxy(target, {
    get(_target, property, receiver) {
      if (property === 'length') return log.length
      if (property === Symbol.iterator) {
        return function* () {
          for (let index = 0; index < log.length; index++) yield log.get(index)
        }
      }
      if (property === 'at') {
        return (index) => {
          const actual = index < 0 ? log.length + index : index
          return log.get(actual)
        }
      }
      if (property === 'slice') {
        return (start, end) => log.slice(start ?? 0, end ?? log.length)
      }
      if (property === 'forEach' || property === 'map' || property === 'some'
        || property === 'every' || property === 'filter' || property === 'find') {
        return (callback, thisArg) => {
          const materialized = log.materialize()
          return materialized[property](callback, thisArg)
        }
      }
      if (typeof property === 'string' && /^(0|[1-9]\d*)$/.test(property)) {
        return log.get(Number(property))
      }
      return Reflect.get(target, property, receiver)
    },
    has(_target, property) {
      if (typeof property === 'string' && /^(0|[1-9]\d*)$/.test(property)) {
        return Number(property) < log.length
      }
      return property === 'length'
    },
  })
}
