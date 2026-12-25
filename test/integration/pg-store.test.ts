import { afterEach, describe, expect, it } from 'vitest';
import { migrate } from '../../src/db/migrations.js';
import { QueryEngine } from '../../src/query/engine.js';
import { PgChunkStore } from '../../src/tsdb/pg-store.js';
import { matcher } from '../../src/tsdb/postings.js';
import { TSDB } from '../../src/tsdb/tsdb.js';
import { MIN, SEC, series, tempDir } from '../helpers.js';
import { TEST_DATABASE_URL, freshStore } from './pg.js';

const open: PgChunkStore[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((s) => s.close()));
});

describe('PostgreSQL chunk store', () => {
  it('is idempotent to migrate concurrently', async () => {
    const store = await freshStore();
    open.push(store);
    const results = await Promise.all([migrate(store.pool), migrate(store.pool), migrate(store.pool)]);
    expect(results.flat()).toEqual([]); // already applied by freshStore()
  });

  it('assigns one id per series key even under concurrent creation', async () => {
    const store = await freshStore();
    open.push(store);
    const ids = await Promise.all(
      Array.from({ length: 10 }, () => store.getOrCreateSeries('up{job="x"}', { __name__: 'up', job: 'x' })),
    );
    expect(new Set(ids).size).toBe(1);
  });

  it('persists flushed chunks and serves identical query results after a restart', async () => {
    const store = await freshStore();
    open.push(store);
    const dir = tempDir();
    const now = () => 10 ** 13;
    const { db } = await TSDB.open({ dir, store, now, chunkMaxSamples: 30 });
    const samples = [
      ...series({ __name__: 'reqs_total', instance: 'a' }, 0, 30 * MIN, 15 * SEC, (t) => t / 1000),
      ...series({ __name__: 'reqs_total', instance: 'b' }, 0, 30 * MIN, 15 * SEC, (t) => (2 * t) / 1000),
    ];
    expect((await db.append(samples)).accepted).toBe(samples.length);
    const flushed = await db.flush();
    expect(flushed.chunks).toBeGreaterThan(4);
    await db.append([{ labels: { __name__: 'reqs_total', instance: 'a' }, t: 31 * MIN, v: 1860 }]);
    const q = 'sum(rate(reqs_total[5m]))';
    const before = await new QueryEngine(db).range(q, 10 * MIN, 31 * MIN, MIN);

    // "Restart": new pool, new TSDB over the same WAL dir.
    const store2 = PgChunkStore.fromUrl(TEST_DATABASE_URL);
    open.push(store2);
    const reopened = await TSDB.open({ dir, store: store2, now });
    expect(reopened.replay.samples).toBe(1); // only the unflushed sample comes from the WAL
    const after = await new QueryEngine(reopened.db).range(q, 10 * MIN, 31 * MIN, MIN);
    expect(after.result).toEqual(before.result);
    expect(after.result[0]!.points[0]![1]).toBeCloseTo(3, 10);

    const stats = await store2.stats();
    expect(stats.series).toBe(2);
    expect(stats.bytes / samples.length).toBeLessThan(4); // compressed, not 16 bytes/sample
    await reopened.db.close();
  });

  it('applies retention by deleting chunks that end before the cutoff', async () => {
    const store = await freshStore();
    open.push(store);
    const { db } = await TSDB.open({ dir: tempDir(), store, now: () => 10 ** 13, chunkMaxSamples: 10 });
    await db.append(series({ __name__: 'g' }, 0, 99 * SEC, SEC, (_t, i) => i));
    await db.flush();
    expect(await store.deleteChunksBefore(50 * SEC)).toBe(5);
    const [s] = await db.select([matcher('__name__', '=', 'g')], 0, 100 * SEC);
    expect(s!.timestamps[0]).toBe(50 * SEC);
    await db.close();
  });
});
