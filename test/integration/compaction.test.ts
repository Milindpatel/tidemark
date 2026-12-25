import { afterEach, describe, expect, it } from 'vitest';
import { QueryEngine } from '../../src/query/engine.js';
import type { PgChunkStore } from '../../src/tsdb/pg-store.js';
import { TSDB } from '../../src/tsdb/tsdb.js';
import { Compactor } from '../../src/worker/compactor.js';
import { MIN, SEC, series, tempDir } from '../helpers.js';
import { freshStore } from './pg.js';

let store: PgChunkStore | null = null;
afterEach(async () => {
  await store?.close();
  store = null;
});

const NOW = 10 ** 13;

/** Ingests `seriesCount` series, flushing every `flushEvery` samples to create many small chunks. */
async function fragmentedDb(seriesCount: number, samplesPerSeries: number, flushEvery: number) {
  store = await freshStore();
  const { db } = await TSDB.open({ dir: tempDir(), store, now: () => NOW });
  for (let start = 0; start < samplesPerSeries; start += flushEvery) {
    const batch = [];
    for (let s = 0; s < seriesCount; s++) {
      batch.push(
        ...series(
          { __name__: 'reqs_total', shard: String(s) },
          start * 15 * SEC,
          (Math.min(start + flushEvery, samplesPerSeries) - 1) * 15 * SEC,
          15 * SEC,
          (t) => (t / 1000) * (s + 1),
        ),
      );
    }
    await db.append(batch);
    await db.flush();
  }
  return db;
}

async function chunkCount(): Promise<number> {
  const { rows } = await store!.pool.query<{ n: number }>('SELECT count(*)::int AS n FROM chunks');
  return rows[0]!.n;
}

describe('compaction worker', () => {
  it('merges small chunks into full ones without changing query results', async () => {
    const db = await fragmentedDb(3, 240, 20); // 12 chunks of 20 samples per series
    expect(await chunkCount()).toBe(36);
    const engine = new QueryEngine(db);
    const q = 'sum by (shard) (rate(reqs_total[5m]))';
    const before = await engine.range(q, 10 * MIN, 59 * MIN, MIN);

    const compactor = new Compactor(store!.pool, {
      workerId: 'w1',
      targetSamples: 120,
      settleMs: 0,
      now: () => NOW,
    });
    const stats = await compactor.runOnce();
    expect(stats).toMatchObject({ series: 3, chunksIn: 36, chunksOut: 6, samples: 720 });
    expect(stats.bytesOut).toBeLessThan(stats.bytesIn);
    expect(await chunkCount()).toBe(6);

    const after = await engine.range(q, 10 * MIN, 59 * MIN, MIN);
    expect(after.result).toEqual(before.result);

    const { rows } = await store!.pool.query<{ level: number }>('SELECT DISTINCT level FROM chunks');
    expect(rows.map((r) => r.level)).toEqual([1]);
    // A second run finds nothing left to do.
    expect((await compactor.runOnce()).series).toBe(0);
    await db.close();
  });

  it('lets concurrent workers split the work without compacting a series twice', async () => {
    const db = await fragmentedDb(40, 60, 10); // 6 chunks per series
    const make = (id: string) =>
      new Compactor(store!.pool, {
        workerId: id,
        targetSamples: 120,
        settleMs: 0,
        batchSeries: 3,
        now: () => NOW,
      });
    const results = await Promise.all([make('a').runOnce(), make('b').runOnce(), make('c').runOnce()]);
    const total = results.reduce((n, r) => n + r.series, 0);
    expect(total).toBe(40);
    expect(results.reduce((n, r) => n + r.chunksIn, 0)).toBe(240);
    expect(await chunkCount()).toBe(40);
    const { rows } = await store!.pool.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM maintenance_runs WHERE series > 0',
    );
    expect(rows[0]!.n).toBeGreaterThanOrEqual(1);
    const [s] = await db.select([{ name: 'shard', op: '=', value: '7' }], 0, NOW);
    expect(s!.timestamps).toHaveLength(60);
    await db.close();
  });

  it('leaves recent (unsettled) chunks and full chunks alone', async () => {
    const db = await fragmentedDb(1, 60, 10);
    const settle = new Compactor(store!.pool, {
      workerId: 'w',
      settleMs: NOW, // everything is "too recent"
      now: () => NOW,
    });
    expect((await settle.runOnce()).series).toBe(0);
    const full = new Compactor(store!.pool, {
      workerId: 'w',
      targetSamples: 10,
      settleMs: 0,
      now: () => NOW,
    });
    expect((await full.runOnce()).series).toBe(0); // chunks already have targetSamples
    expect(await chunkCount()).toBe(6);
    await db.close();
  });
});
