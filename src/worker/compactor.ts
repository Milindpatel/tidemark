import type pg from 'pg';
import { decodeChunk, encodeSamples } from '../tsdb/gorilla.js';

export interface CompactorOptions {
  workerId: string;
  /** Chunks below this sample count are "small" and eligible for merging. */
  targetSamples?: number;
  /** A series needs at least this many small, settled chunks to be worth compacting. */
  minChunks?: number;
  /** Only chunks that ended more than this long ago are touched (late flushes settle first). */
  settleMs?: number;
  /** Chunks entirely older than now - retentionMs are deleted. 0 disables retention. */
  retentionMs?: number;
  /** Series locked and compacted per transaction. */
  batchSeries?: number;
  /** Upper bound on series handled by one runOnce() call. */
  maxSeriesPerRun?: number;
  now?: () => number;
}

export interface CompactionStats {
  series: number;
  chunksIn: number;
  chunksOut: number;
  samples: number;
  bytesIn: number;
  bytesOut: number;
  deleted: number;
}

interface ChunkRow {
  id: number;
  min_t: number;
  max_t: number;
  num_samples: number;
  level: number;
  data: Buffer;
}

/**
 * Background maintenance over the chunk table.
 *
 * Head flushes produce many small level-0 chunks (every flush seals the open
 * chunk of every series). Compaction rewrites runs of consecutive small chunks
 * into full-size chunks, which restores Gorilla's compression ratio and cuts
 * row count for reads. Retention deletes chunks past the retention window.
 *
 * Any number of workers can run concurrently: each transaction claims a batch
 * of series with `FOR UPDATE SKIP LOCKED`, so two workers never rewrite the
 * same series, and the delete+insert swap is atomic for concurrent readers.
 */
export class Compactor {
  private readonly o: Required<CompactorOptions>;

  constructor(
    private readonly pool: pg.Pool,
    options: CompactorOptions,
  ) {
    this.o = {
      targetSamples: 1200,
      minChunks: 4,
      settleMs: 10 * 60_000,
      retentionMs: 0,
      batchSeries: 25,
      maxSeriesPerRun: 1000,
      now: Date.now,
      ...options,
    };
  }

  async runOnce(): Promise<CompactionStats> {
    const startedAt = new Date();
    const stats: CompactionStats = {
      series: 0,
      chunksIn: 0,
      chunksOut: 0,
      samples: 0,
      bytesIn: 0,
      bytesOut: 0,
      deleted: 0,
    };
    const now = this.o.now();
    if (this.o.retentionMs > 0) {
      const res = await this.pool.query('DELETE FROM chunks WHERE max_t < $1', [now - this.o.retentionMs]);
      stats.deleted = res.rowCount ?? 0;
    }
    const cutoff = now - this.o.settleMs;
    // Series already visited this run are excluded so a series whose small chunks
    // are not consecutive (nothing to merge) cannot be re-claimed forever.
    const visited: number[] = [];
    while (visited.length < this.o.maxSeriesPerRun) {
      const handled = await this.compactBatch(cutoff, stats, visited);
      if (handled === 0) break;
    }
    if (stats.series > 0 || stats.deleted > 0) {
      await this.pool.query(
        `INSERT INTO maintenance_runs (worker, kind, series, chunks_in, chunks_out, deleted, started_at)
         VALUES ($1, 'compaction', $2, $3, $4, $5, $6)`,
        [this.o.workerId, stats.series, stats.chunksIn, stats.chunksOut, stats.deleted, startedAt],
      );
    }
    return stats;
  }

  private async compactBatch(cutoff: number, stats: CompactionStats, visited: number[]): Promise<number> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const { rows: claimed } = await client.query<{ id: number }>(
        `SELECT s.id FROM series s
          WHERE (SELECT count(*) FROM chunks c
                  WHERE c.series_id = s.id AND c.max_t < $1 AND c.num_samples < $2) >= $3
            AND s.id <> ALL($5::bigint[])
          ORDER BY s.id
          LIMIT $4
          FOR UPDATE OF s SKIP LOCKED`,
        [cutoff, this.o.targetSamples, this.o.minChunks, this.o.batchSeries, visited],
      );
      let compacted = 0;
      for (const { id } of claimed) {
        if (await this.compactSeries(client, id, cutoff, stats)) compacted++;
        visited.push(id);
      }
      await client.query('COMMIT');
      stats.series += compacted;
      return claimed.length;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  private async compactSeries(
    client: pg.PoolClient,
    seriesId: number,
    cutoff: number,
    stats: CompactionStats,
  ): Promise<boolean> {
    const { rows } = await client.query<ChunkRow>(
      `SELECT id, min_t, max_t, num_samples, level, data FROM chunks
        WHERE series_id = $1 AND max_t < $2 ORDER BY min_t, id`,
      [seriesId, cutoff],
    );
    // Only merge runs of *consecutive* small chunks so outputs never overlap a full chunk.
    const runs: ChunkRow[][] = [];
    let run: ChunkRow[] = [];
    for (const r of rows) {
      if (r.num_samples < this.o.targetSamples) run.push(r);
      else {
        if (run.length > 1) runs.push(run);
        run = [];
      }
    }
    if (run.length > 1) runs.push(run);

    for (const group of runs) {
      const ts: number[] = [];
      const vs: number[] = [];
      for (const c of group) {
        const d = decodeChunk(new Uint8Array(c.data.buffer, c.data.byteOffset, c.data.byteLength));
        for (let i = 0; i < d.timestamps.length; i++) {
          const t = d.timestamps[i]!;
          if (ts.length > 0 && t <= ts[ts.length - 1]!) continue; // drop duplicates from replay overlap
          ts.push(t);
          vs.push(d.values[i]!);
        }
        stats.bytesIn += c.data.length;
      }
      const level = Math.max(...group.map((c) => c.level)) + 1;
      const values: unknown[] = [];
      const tuples: string[] = [];
      for (let i = 0; i < ts.length; i += this.o.targetSamples) {
        const enc = encodeSamples(
          ts.slice(i, i + this.o.targetSamples),
          vs.slice(i, i + this.o.targetSamples),
        );
        const data = Buffer.from(enc.bytes());
        const b = values.length;
        values.push(seriesId, enc.minT, enc.maxT, enc.count, level, data);
        tuples.push(`($${b + 1}, $${b + 2}, $${b + 3}, $${b + 4}, $${b + 5}, $${b + 6})`);
        stats.bytesOut += data.length;
        stats.chunksOut++;
      }
      await client.query('DELETE FROM chunks WHERE id = ANY($1::bigint[])', [group.map((c) => c.id)]);
      if (tuples.length > 0) {
        await client.query(
          `INSERT INTO chunks (series_id, min_t, max_t, num_samples, level, data) VALUES ${tuples.join(',')}`,
          values,
        );
      }
      stats.chunksIn += group.length;
      stats.samples += ts.length;
    }
    return runs.length > 0;
  }
}
