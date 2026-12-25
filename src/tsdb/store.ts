import type { Labels } from '../labels.js';

/** A sealed, immutable compressed chunk belonging to one series. */
export interface ChunkRecord {
  seriesId: number;
  minT: number;
  maxT: number;
  count: number;
  data: Uint8Array;
  /** 0 = flushed from the head, 1+ = produced by compaction. */
  level?: number;
}

export interface StoredSeries {
  id: number;
  labels: Labels;
  /** Newest timestamp persisted for the series, or null if it has no chunks. */
  maxT: number | null;
}

export interface CompactionResult {
  series: number;
  chunksIn: number;
  chunksOut: number;
}

/**
 * Durable storage for series metadata and sealed chunks. The head block and
 * WAL live in the TSDB process; everything else lives behind this interface.
 */
export interface ChunkStore {
  init(): Promise<void>;
  /** Idempotently registers a series, returning its stable numeric id. */
  getOrCreateSeries(key: string, labels: Labels): Promise<number>;
  loadSeries(): Promise<StoredSeries[]>;
  writeChunks(chunks: readonly ChunkRecord[]): Promise<void>;
  /** Chunks overlapping [minT, maxT] for the given series, ordered by minT. */
  readChunks(seriesIds: readonly number[], minT: number, maxT: number): Promise<Map<number, ChunkRecord[]>>;
  /** Deletes chunks that end before `t`. Returns the number deleted. */
  deleteChunksBefore(t: number): Promise<number>;
  stats(): Promise<{ series: number; chunks: number; bytes: number }>;
  close(): Promise<void>;
}

/** In-process store used by unit tests and the zero-dependency demo mode. */
export class MemoryChunkStore implements ChunkStore {
  private nextId = 1;
  private readonly byKey = new Map<string, number>();
  private readonly series = new Map<number, Labels>();
  private chunks: ChunkRecord[] = [];

  async init(): Promise<void> {}

  async getOrCreateSeries(key: string, labels: Labels): Promise<number> {
    const existing = this.byKey.get(key);
    if (existing !== undefined) return existing;
    const id = this.nextId++;
    this.byKey.set(key, id);
    this.series.set(id, labels);
    return id;
  }

  async loadSeries(): Promise<StoredSeries[]> {
    const maxT = new Map<number, number>();
    for (const c of this.chunks) maxT.set(c.seriesId, Math.max(maxT.get(c.seriesId) ?? -Infinity, c.maxT));
    return [...this.series].map(([id, labels]) => ({ id, labels, maxT: maxT.get(id) ?? null }));
  }

  async writeChunks(chunks: readonly ChunkRecord[]): Promise<void> {
    for (const c of chunks) this.chunks.push({ ...c, data: c.data.slice(), level: c.level ?? 0 });
  }

  async readChunks(
    seriesIds: readonly number[],
    minT: number,
    maxT: number,
  ): Promise<Map<number, ChunkRecord[]>> {
    const wanted = new Set(seriesIds);
    const out = new Map<number, ChunkRecord[]>();
    for (const c of this.chunks) {
      if (!wanted.has(c.seriesId) || c.maxT < minT || c.minT > maxT) continue;
      let list = out.get(c.seriesId);
      if (!list) out.set(c.seriesId, (list = []));
      list.push(c);
    }
    for (const list of out.values()) list.sort((a, b) => a.minT - b.minT);
    return out;
  }

  async deleteChunksBefore(t: number): Promise<number> {
    const before = this.chunks.length;
    this.chunks = this.chunks.filter((c) => c.maxT >= t);
    return before - this.chunks.length;
  }

  async stats(): Promise<{ series: number; chunks: number; bytes: number }> {
    return {
      series: this.series.size,
      chunks: this.chunks.length,
      bytes: this.chunks.reduce((n, c) => n + c.data.length, 0),
    };
  }

  async close(): Promise<void> {}
}
