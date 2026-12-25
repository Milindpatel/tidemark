import pg from 'pg';
import { migrate } from '../db/migrations.js';
import type { Labels } from '../labels.js';
import type { ChunkRecord, ChunkStore, StoredSeries } from './store.js';

// bigint columns come back as strings by default; our values fit in doubles.
pg.types.setTypeParser(pg.types.builtins.INT8, (v) => Number(v));

export class PgChunkStore implements ChunkStore {
  constructor(readonly pool: pg.Pool) {}

  static fromUrl(url: string, max = 10): PgChunkStore {
    return new PgChunkStore(new pg.Pool({ connectionString: url, max }));
  }

  async init(): Promise<void> {
    await migrate(this.pool);
  }

  async getOrCreateSeries(key: string, labels: Labels): Promise<number> {
    // DO UPDATE (a no-op write) makes RETURNING yield the id on conflict too.
    const { rows } = await this.pool.query<{ id: number }>(
      `INSERT INTO series (key, labels) VALUES ($1, $2)
       ON CONFLICT (key) DO UPDATE SET key = EXCLUDED.key
       RETURNING id`,
      [key, JSON.stringify(labels)],
    );
    return rows[0]!.id;
  }

  async loadSeries(): Promise<StoredSeries[]> {
    const { rows } = await this.pool.query<{ id: number; labels: Labels; max_t: number | null }>(
      `SELECT s.id, s.labels, (SELECT max(c.max_t) FROM chunks c WHERE c.series_id = s.id) AS max_t
         FROM series s ORDER BY s.id`,
    );
    return rows.map((r) => ({ id: r.id, labels: r.labels, maxT: r.max_t }));
  }

  async writeChunks(chunks: readonly ChunkRecord[]): Promise<void> {
    if (chunks.length === 0) return;
    // One multi-row insert per batch inside a transaction: a flush is all-or-nothing.
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const BATCH = 500;
      for (let i = 0; i < chunks.length; i += BATCH) {
        const slice = chunks.slice(i, i + BATCH);
        const values: unknown[] = [];
        const tuples = slice.map((c, j) => {
          values.push(c.seriesId, c.minT, c.maxT, c.count, c.level ?? 0, Buffer.from(c.data));
          const b = j * 6;
          return `($${b + 1}, $${b + 2}, $${b + 3}, $${b + 4}, $${b + 5}, $${b + 6})`;
        });
        await client.query(
          `INSERT INTO chunks (series_id, min_t, max_t, num_samples, level, data) VALUES ${tuples.join(',')}`,
          values,
        );
      }
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  async readChunks(
    seriesIds: readonly number[],
    minT: number,
    maxT: number,
  ): Promise<Map<number, ChunkRecord[]>> {
    const out = new Map<number, ChunkRecord[]>();
    if (seriesIds.length === 0) return out;
    const { rows } = await this.pool.query<{
      series_id: number;
      min_t: number;
      max_t: number;
      num_samples: number;
      level: number;
      data: Buffer;
    }>(
      `SELECT series_id, min_t, max_t, num_samples, level, data
         FROM chunks
        WHERE series_id = ANY($1::bigint[]) AND max_t >= $2 AND min_t <= $3
        ORDER BY series_id, min_t`,
      [seriesIds, minT, maxT],
    );
    for (const r of rows) {
      let list = out.get(r.series_id);
      if (!list) out.set(r.series_id, (list = []));
      list.push({
        seriesId: r.series_id,
        minT: r.min_t,
        maxT: r.max_t,
        count: r.num_samples,
        level: r.level,
        data: new Uint8Array(r.data.buffer, r.data.byteOffset, r.data.byteLength),
      });
    }
    return out;
  }

  async deleteChunksBefore(t: number): Promise<number> {
    const res = await this.pool.query('DELETE FROM chunks WHERE max_t < $1', [t]);
    return res.rowCount ?? 0;
  }

  async stats(): Promise<{ series: number; chunks: number; bytes: number }> {
    const { rows } = await this.pool.query<{ series: number; chunks: number; bytes: number }>(
      `SELECT (SELECT count(*) FROM series)::int AS series,
              count(*)::int AS chunks,
              coalesce(sum(octet_length(data)), 0)::bigint AS bytes
         FROM chunks`,
    );
    return rows[0]!;
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
