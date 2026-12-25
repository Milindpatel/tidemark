import { ValidationError, QueryExecutionError } from '../errors.js';
import { normalizeLabels, seriesKey, type Labels } from '../labels.js';
import { Registry } from '../metrics.js';
import { ChunkEncoder, decodeChunk } from './gorilla.js';
import { PostingsIndex, type Matcher } from './postings.js';
import type { ChunkRecord, ChunkStore } from './store.js';
import { WAL, encodeSamplesRecord, encodeSeriesRecord, type FsyncMode, type WalSample } from './wal.js';

export interface Sample {
  labels: Record<string, string>;
  /** Unix epoch milliseconds (integer). */
  t: number;
  v: number;
}

export interface Rejection {
  series: string;
  t: number;
  reason: 'out_of_order' | 'duplicate_timestamp' | 'too_far_in_future' | 'invalid' | 'series_limit';
  message: string;
}

export interface AppendResult {
  accepted: number;
  duplicates: number;
  rejected: Rejection[];
}

export interface SeriesData {
  id: number;
  labels: Labels;
  timestamps: number[];
  values: number[];
}

export interface TSDBOptions {
  dir: string;
  store: ChunkStore;
  fsync?: FsyncMode;
  /** Seal the head chunk after this many samples (Gorilla sweet spot is ~120). */
  chunkMaxSamples?: number;
  /** Seal the head chunk once it spans this many milliseconds. */
  chunkMaxSpanMs?: number;
  /** Reject samples further than this into the future. */
  maxFutureMs?: number;
  /** Hard cap on active series (cardinality guard). */
  maxSeries?: number;
  /** Cap on series touched by a single select. */
  maxSeriesPerSelect?: number;
  now?: () => number;
  metrics?: Registry;
}

interface SealedChunk extends Omit<ChunkRecord, 'seriesId'> {
  inflight: boolean;
}

interface MemSeries {
  id: number;
  labels: Labels;
  key: string;
  active: ChunkEncoder | null;
  sealed: SealedChunk[];
  lastT: number;
  lastV: number | undefined;
  loggedInSegment: number;
}

function sameValue(a: number, b: number | undefined): boolean {
  // An unknown previous value (series reloaded from the store) counts as a re-send.
  return b === undefined || a === b || (Number.isNaN(a) && Number.isNaN(b));
}

/**
 * The time-series database: an in-memory head block (one open Gorilla chunk
 * per series) protected by a WAL, a postings index, and a durable chunk store.
 */
export class TSDB {
  private readonly series = new Map<number, MemSeries>();
  private readonly byKey = new Map<string, MemSeries>();
  private readonly index = new PostingsIndex();
  private readonly creating = new Map<string, Promise<number>>();
  private flushing: Promise<FlushResult> | null = null;
  private readonly opts: Required<Omit<TSDBOptions, 'metrics'>>;
  readonly metrics: Registry;
  private readonly m: Record<
    'ingested' | 'rejected' | 'flushes' | 'flushedChunks',
    ReturnType<Registry['counter']>
  >;
  private closed = false;

  private constructor(
    options: TSDBOptions,
    private readonly wal: WAL,
  ) {
    this.opts = {
      fsync: 'always',
      chunkMaxSamples: 120,
      chunkMaxSpanMs: 2 * 60 * 60 * 1000,
      maxFutureMs: 10 * 60 * 1000,
      maxSeries: 1_000_000,
      maxSeriesPerSelect: 50_000,
      now: Date.now,
      ...options,
    };
    this.metrics = options.metrics ?? new Registry();
    this.m = {
      ingested: this.metrics.counter('tidemark_samples_ingested_total', 'Samples accepted into the head'),
      rejected: this.metrics.counter('tidemark_samples_rejected_total', 'Samples rejected, by reason'),
      flushes: this.metrics.counter('tidemark_head_flushes_total', 'Head flushes, by outcome'),
      flushedChunks: this.metrics.counter('tidemark_chunks_flushed_total', 'Chunks written to the store'),
    };
    this.metrics.gauge('tidemark_head_series', 'Series in the head index', () => this.series.size);
    this.metrics.gauge('tidemark_head_chunks', 'Unflushed chunks in the head', () => this.headChunkCount());
    this.metrics.gauge('tidemark_wal_bytes_written', 'Bytes written to the WAL since start', () => {
      return this.wal.totalBytesWritten;
    });
  }

  static async open(
    options: TSDBOptions,
  ): Promise<{ db: TSDB; replay: { samples: number; skipped: number; truncatedBytes: number } }> {
    await options.store.init();
    const wal = WAL.open(options.dir, options.fsync ?? 'always');
    const db = new TSDB(options, wal);
    for (const s of await options.store.loadSeries()) {
      const mem = db.register(s.id, s.labels);
      mem.lastT = s.maxT ?? -Infinity;
    }
    let skipped = 0;
    let applied = 0;
    const stats = wal.replay({
      series: (id, labels) => {
        db.register(id, labels);
      },
      samples: (samples) => {
        for (const s of samples) {
          const mem = db.series.get(s.seriesId);
          // Samples at or before the persisted max were flushed before a crash; skip them.
          if (!mem || s.t <= mem.lastT) {
            skipped++;
            continue;
          }
          db.appendToHead(mem, s.t, s.v);
          applied++;
        }
      },
    });
    return { db, replay: { samples: applied, skipped, truncatedBytes: stats.truncatedBytes } };
  }

  private register(id: number, labels: Labels): MemSeries {
    const existing = this.series.get(id);
    if (existing) return existing;
    const key = seriesKey(labels);
    const mem: MemSeries = {
      id,
      labels,
      key,
      active: null,
      sealed: [],
      lastT: -Infinity,
      lastV: undefined,
      loggedInSegment: -1,
    };
    this.series.set(id, mem);
    this.byKey.set(key, mem);
    this.index.add(id, labels);
    return mem;
  }

  private async resolve(key: string, labels: Labels): Promise<MemSeries> {
    const known = this.byKey.get(key);
    if (known) return known;
    let pending = this.creating.get(key);
    if (!pending) {
      if (this.series.size >= this.opts.maxSeries) {
        throw new ValidationError(`series limit of ${this.opts.maxSeries} reached`);
      }
      pending = this.opts.store.getOrCreateSeries(key, labels).finally(() => this.creating.delete(key));
      this.creating.set(key, pending);
    }
    const id = await pending;
    return this.register(id, labels);
  }

  /**
   * Appends a batch. Validation and series resolution happen first; then, with
   * no awaits in between, ordering is checked, the batch is written to the WAL
   * (one write + fsync) and applied to the head. A sample is acknowledged only
   * once it is durable in the WAL.
   */
  async append(samples: readonly Sample[]): Promise<AppendResult> {
    if (this.closed) throw new Error('TSDB is closed');
    const result: AppendResult = { accepted: 0, duplicates: 0, rejected: [] };
    const now = this.opts.now();
    const prepared: Array<{ key: string; labels: Labels; t: number; v: number }> = [];
    for (const s of samples) {
      let labels: Labels;
      try {
        labels = normalizeLabels(s.labels);
        if (!Number.isSafeInteger(s.t)) throw new ValidationError(`timestamp must be integer milliseconds`);
        if (typeof s.v !== 'number') throw new ValidationError('value must be a number');
      } catch (err) {
        this.reject(result, String(s.labels?.__name__ ?? '?'), s.t, 'invalid', (err as Error).message);
        continue;
      }
      const key = seriesKey(labels);
      if (s.t > now + this.opts.maxFutureMs) {
        this.reject(result, key, s.t, 'too_far_in_future', 'sample timestamp is too far in the future');
        continue;
      }
      prepared.push({ key, labels, t: s.t, v: s.v });
    }

    const resolved = new Map<string, MemSeries>();
    const unique = new Map<string, Labels>();
    for (const p of prepared) unique.set(p.key, p.labels);
    await Promise.all(
      [...unique].map(async ([key, labels]) => {
        try {
          resolved.set(key, await this.resolve(key, labels));
        } catch (err) {
          if (!(err instanceof ValidationError)) throw err;
        }
      }),
    );

    // ---- synchronous critical section: validate order, WAL, head ----
    const bySeries = new Map<MemSeries, Array<{ t: number; v: number }>>();
    for (const p of prepared) {
      const mem = resolved.get(p.key);
      if (!mem) {
        this.reject(result, p.key, p.t, 'series_limit', `series limit of ${this.opts.maxSeries} reached`);
        continue;
      }
      let list = bySeries.get(mem);
      if (!list) bySeries.set(mem, (list = []));
      list.push({ t: p.t, v: p.v });
    }
    const records: Buffer[] = [];
    const walSamples: WalSample[] = [];
    const apply: Array<{ mem: MemSeries; t: number; v: number }> = [];
    const segment = this.wal.currentSegment;
    for (const [mem, list] of bySeries) {
      list.sort((a, b) => a.t - b.t);
      let lastT = mem.lastT;
      let lastV = mem.lastV;
      let any = false;
      for (const { t, v } of list) {
        if (t < lastT) {
          this.reject(
            result,
            mem.key,
            t,
            'out_of_order',
            `sample at ${t} is older than newest sample ${lastT}`,
          );
          continue;
        }
        if (t === lastT) {
          if (sameValue(v, lastV)) result.duplicates++;
          else
            this.reject(
              result,
              mem.key,
              t,
              'duplicate_timestamp',
              `different value for existing timestamp ${t}`,
            );
          continue;
        }
        walSamples.push({ seriesId: mem.id, t, v });
        apply.push({ mem, t, v });
        lastT = t;
        lastV = v;
        any = true;
      }
      if (any && mem.loggedInSegment !== segment) {
        records.push(encodeSeriesRecord(mem.id, mem.labels));
        mem.loggedInSegment = segment;
      }
    }
    if (walSamples.length > 0) {
      records.push(encodeSamplesRecord(walSamples));
      this.wal.write(records);
      for (const a of apply) this.appendToHead(a.mem, a.t, a.v);
    }
    result.accepted = apply.length;
    if (apply.length > 0) this.m.ingested.inc({}, apply.length);
    return result;
  }

  private reject(
    result: AppendResult,
    series: string,
    t: number,
    reason: Rejection['reason'],
    message: string,
  ) {
    result.rejected.push({ series, t, reason, message });
    this.m.rejected.inc({ reason });
  }

  private appendToHead(mem: MemSeries, t: number, v: number): void {
    const a = mem.active;
    if (a && (a.count >= this.opts.chunkMaxSamples || t - a.minT >= this.opts.chunkMaxSpanMs)) {
      this.seal(mem);
    }
    if (!mem.active) mem.active = new ChunkEncoder();
    mem.active.append(t, v);
    mem.lastT = t;
    mem.lastV = v;
  }

  private seal(mem: MemSeries): void {
    const a = mem.active;
    if (!a || a.count === 0) return;
    mem.sealed.push({
      minT: a.minT,
      maxT: a.maxT,
      count: a.count,
      data: a.bytes(),
      inflight: false,
      level: 0,
    });
    mem.active = null;
  }

  private headChunkCount(): number {
    let n = 0;
    for (const s of this.series.values()) n += s.sealed.length + (s.active ? 1 : 0);
    return n;
  }

  /**
   * Seals every open chunk, rotates the WAL and writes the sealed chunks to the
   * store in one transaction. Old WAL segments are deleted only after the store
   * write commits, so a crash at any point loses nothing: replay re-applies
   * samples newer than what the store holds.
   */
  flush(): Promise<FlushResult> {
    if (!this.flushing) {
      this.flushing = this.doFlush().finally(() => {
        this.flushing = null;
      });
    }
    return this.flushing;
  }

  private async doFlush(): Promise<FlushResult> {
    const batch: Array<{ mem: MemSeries; chunk: SealedChunk }> = [];
    for (const mem of this.series.values()) {
      this.seal(mem);
      for (const chunk of mem.sealed) {
        if (chunk.inflight) continue;
        chunk.inflight = true;
        batch.push({ mem, chunk });
      }
    }
    if (batch.length === 0) return { chunks: 0, samples: 0, walSegmentsRemoved: 0 };
    const segment = this.wal.rotate();
    try {
      await this.opts.store.writeChunks(
        batch.map(({ mem, chunk }) => ({
          seriesId: mem.id,
          minT: chunk.minT,
          maxT: chunk.maxT,
          count: chunk.count,
          data: chunk.data,
          level: 0,
        })),
      );
    } catch (err) {
      for (const { chunk } of batch) chunk.inflight = false;
      this.m.flushes.inc({ outcome: 'error' });
      throw err;
    }
    let samples = 0;
    for (const { mem, chunk } of batch) {
      mem.sealed.splice(mem.sealed.indexOf(chunk), 1);
      samples += chunk.count;
    }
    const removed = this.wal.removeSegmentsBefore(segment);
    this.m.flushes.inc({ outcome: 'ok' });
    this.m.flushedChunks.inc({}, batch.length);
    return { chunks: batch.length, samples, walSegmentsRemoved: removed };
  }

  /** Returns raw samples within [minT, maxT] for every series matching all matchers. */
  async select(matchers: readonly Matcher[], minT: number, maxT: number): Promise<SeriesData[]> {
    const ids = this.index.select(matchers);
    if (ids.length > this.opts.maxSeriesPerSelect) {
      throw new QueryExecutionError(
        `selector matched ${ids.length} series, above the limit of ${this.opts.maxSeriesPerSelect}`,
      );
    }
    if (ids.length === 0) return [];
    const stored = await this.opts.store.readChunks(ids, minT, maxT);
    const out: SeriesData[] = [];
    for (const id of ids) {
      const mem = this.series.get(id)!;
      const sources: Array<{ minT: number; maxT: number; data: Uint8Array }> = [...(stored.get(id) ?? [])];
      for (const c of mem.sealed) sources.push(c);
      if (mem.active && mem.active.count > 0) {
        sources.push({ minT: mem.active.minT, maxT: mem.active.maxT, data: mem.active.bytes() });
      }
      const data = mergeChunks(sources, minT, maxT);
      if (data.timestamps.length > 0) out.push({ id, labels: mem.labels, ...data });
    }
    return out;
  }

  seriesLabels(matchers: readonly Matcher[]): Labels[] {
    return this.index.select(matchers).map((id) => this.index.labels(id)!);
  }

  labelNames(): string[] {
    return this.index.labelNames();
  }

  labelValues(name: string): string[] {
    return this.index.labelValues(name);
  }

  async stats() {
    let headSamples = 0;
    let headBytes = 0;
    for (const s of this.series.values()) {
      for (const c of s.sealed) {
        headSamples += c.count;
        headBytes += c.data.length;
      }
      if (s.active) {
        headSamples += s.active.count;
        headBytes += s.active.sizeBytes;
      }
    }
    const store = await this.opts.store.stats();
    return {
      headSeries: this.series.size,
      headChunks: this.headChunkCount(),
      headSamples,
      headBytes,
      bytesPerSample: headSamples > 0 ? headBytes / headSamples : 0,
      walSegment: this.wal.currentSegment,
      walBytesWritten: this.wal.totalBytesWritten,
      store,
      topLabels: this.index.cardinality(),
    };
  }

  async close(options: { flush?: boolean } = {}): Promise<void> {
    if (this.closed) return;
    if (options.flush ?? true) await this.flush();
    this.closed = true;
    this.wal.close();
  }
}

export interface FlushResult {
  chunks: number;
  samples: number;
  walSegmentsRemoved: number;
}

/** Decodes and merges chunk sources, deduplicating timestamps that appear in more than one source. */
export function mergeChunks(
  sources: Array<{ minT: number; maxT: number; data: Uint8Array }>,
  minT: number,
  maxT: number,
): { timestamps: number[]; values: number[] } {
  const relevant = sources.filter((c) => c.maxT >= minT && c.minT <= maxT).sort((a, b) => a.minT - b.minT);
  const timestamps: number[] = [];
  const values: number[] = [];
  let sorted = true;
  for (const c of relevant) {
    const d = decodeChunk(c.data);
    for (let i = 0; i < d.timestamps.length; i++) {
      const t = d.timestamps[i]!;
      if (t < minT || t > maxT) continue;
      if (timestamps.length > 0 && t <= timestamps[timestamps.length - 1]!) sorted = false;
      timestamps.push(t);
      values.push(d.values[i]!);
    }
  }
  if (sorted) return { timestamps, values };
  const order = timestamps.map((_, i) => i).sort((a, b) => timestamps[a]! - timestamps[b]!);
  const ts: number[] = [];
  const vs: number[] = [];
  for (const i of order) {
    const t = timestamps[i]!;
    if (ts.length > 0 && ts[ts.length - 1] === t) continue;
    ts.push(t);
    vs.push(values[i]!);
  }
  return { timestamps: ts, values: vs };
}
