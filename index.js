/**
 * Tail-read session logs for the Web session viewer.
 *
 * The stock cold Session query opens and validates the whole JSONL log before
 * the browser receives its last page. This plugin adds a bounded fast path for
 * current-format, unseeded `.zstd` logs: it decompresses only the final
 * frames, exposes them through a lazy SessionObservation, and loads older
 * frames when the viewer asks for an older page.
 *
 * Scope is deliberately narrow:
 *   - only cold sessions (a live Session still uses the stock path);
 *   - only explicit `projectionMode` reads (the Web history/follow viewer);
 *   - only current-format, unseeded JSONL/Zstandard logs above `minBytes`;
 *   - a stopgap for projections: a cached checkpoint may trail the log by a
 *     bounded number of events; the client accepts that older asOfSeq and
 *     merges later frames. A missing, ahead, or far-behind checkpoint falls
 *     back to the stock full read.
 *
 * The returned observation reports `source: 'live'` so the Web controller's
 * automatic activation path does not reopen the whole log just to promote a
 * passive view. Sending the first message still resumes the Agent through the
 * normal, complete cold-read path.
 */

import { lazyEvents, TailLog } from './reader.js'

export const inject = [
  'sessionQuery',
  'sessionPersistence',
  'sessionData',
  'sessionProjections',
  'sessions',
]

const DEFAULT_MIN_BYTES = 4 * 1024 * 1024
const DEFAULT_MAX_PROJECTION_LAG = 512
const MAX_CACHED_LOGS = 8

function positiveNumber(value, fallback) {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : fallback
}

function stubData(header, log, events) {
  const data = {
    header,
    inheritedEventCount: 0,
    seq: log.length,
    isEmpty: log.length === 0,
    persistedEventCount: log.length,
    readEvents(from = 0, to = log.length) {
      return Promise.resolve(events.slice(from, to))
    },
    eventAt(seq) {
      return events[seq]
    },
    snapshotEvents(from = 0, to = log.length) {
      return events.slice(from, to)
    },
    getState() {
      return undefined
    },
    getStates() {
      return { states: {}, meta: {}, asOfSeq: log.length - 1 }
    },
    readonlyView() {
      return data
    },
  }
  return data
}

function makeObservation(snapshot, log, projections) {
  const events = lazyEvents(log)
  const data = stubData(snapshot.header, log, events)
  const cursor = log.endSeq
  const persistedEventCount = log.length

  const lease = () => {
    let disposed = false
    return {
      source: 'live',
      header: snapshot.header,
      inheritedEventCount: 0,
      persistedEventCount,
      events,
      cursor,
      revision: snapshot.revision,
      ...(projections === undefined ? {} : { projections }),
      data,
      retain() {
        if (disposed) throw new Error(`tail-read observation "${snapshot.header.id}" is disposed`)
        return lease()
      },
      [Symbol.dispose]() {
        disposed = true
      },
    }
  }
  return lease()
}

export function apply(ctx, config = {}) {
  if (config.enabled === false) return
  const minBytes = positiveNumber(config.minBytes, DEFAULT_MIN_BYTES)
  const maxProjectionLag = positiveNumber(config.maxProjectionLag, DEFAULT_MAX_PROJECTION_LAG)
  const debug = config.debug === true
  const query = ctx.sessionQuery
  if (query === undefined || typeof query.observeSession !== 'function') return
  const original = query.observeSession
  /** @type {Map<string, TailLog>} */
  const cache = new Map()
  let disposed = false

  const rememberLog = (sessionId, log) => {
    if (cache.has(sessionId)) cache.delete(sessionId)
    cache.set(sessionId, log)
    if (cache.size > MAX_CACHED_LOGS) {
      const oldest = cache.keys().next().value
      if (oldest !== undefined) cache.delete(oldest)
    }
  }

  const observeCold = async (sessionId, options) => {
    const persistence = ctx.sessionPersistence
    const snapshot = await persistence.stat(
      sessionId,
      options.signal === undefined ? undefined : { signal: options.signal },
    )
    if (options.signal?.aborted === true) return undefined
    if (snapshot === undefined || snapshot.header.id !== sessionId) return undefined
    if (snapshot.formatStatus !== 'current') return undefined
    if (snapshot.header.isSeeded) return undefined
    if (snapshot.location?.kind !== 'jsonl' || !snapshot.location.path.endsWith('.zstd')) return undefined
    if (snapshot.sizeBytes === undefined || snapshot.sizeBytes < minBytes) return undefined
    if (ctx.sessions.get(sessionId) !== undefined) return undefined

    let log = cache.get(sessionId)
    if (log === undefined || log.revision !== snapshot.revision || log.filePath !== snapshot.location.path) {
      log = new TailLog(snapshot.location.path, snapshot.revision, snapshot.sizeBytes).init()
      rememberLog(sessionId, log)
      if (debug) {
        ctx.logger?.info?.(`tail-read: ${sessionId} loaded seq ${log.startSeq}-${log.endSeq}`)
      }
    }

    let projections
    if (options.projectionMode === 'all') {
      const cached = ctx.sessionProjections.getProjectionsFromCache(snapshot.header)
      const cacheSeq = cached?.asOfSeq
      const cacheUsable = cacheSeq !== undefined
        && cacheSeq >= 0
        && cacheSeq <= log.endSeq
        && log.endSeq - cacheSeq <= maxProjectionLag
        && Object.keys(cached.values).length > 0
      if (!cacheUsable) {
        if (debug) {
          ctx.logger?.info?.(
            `tail-read: ${sessionId} no usable projection cache (${cacheSeq ?? 'none'} vs log end ${log.endSeq})`,
          )
        }
        return undefined
      }
      projections = cached
      if (debug && cacheSeq !== log.endSeq) {
        ctx.logger?.info?.(`tail-read: ${sessionId} using projection cache at seq ${cacheSeq}, log end ${log.endSeq}`)
      }
    }
    return makeObservation(snapshot, log, projections)
  }

  const observeSession = async function (sessionId, options = {}) {
    if (disposed || options.projectionMode === undefined) {
      return original.call(query, sessionId, options)
    }
    if (options.signal?.aborted === true || ctx.sessions.get(sessionId) !== undefined) {
      return original.call(query, sessionId, options)
    }
    try {
      const observation = await observeCold(sessionId, options)
      if (observation !== undefined) return observation
    } catch (error) {
      if (debug) {
        ctx.logger?.warn?.(
          `tail-read: falling back for ${String(sessionId)}: ${error instanceof Error ? error.message : String(error)}`,
        )
      }
    }
    return original.call(query, sessionId, options)
  }

  query.observeSession = observeSession
  ctx.effect(() => () => {
    disposed = true
    cache.clear()
    if (query.observeSession === observeSession) query.observeSession = original
  })
}
