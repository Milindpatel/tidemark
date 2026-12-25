import fs from 'node:fs';
import { describe, expect, it } from 'vitest';
import { matcher } from '../../src/tsdb/postings.js';
import { MemoryChunkStore, type ChunkRecord } from '../../src/tsdb/store.js';
import { TSDB } from '../../src/tsdb/tsdb.js';
import { openMemoryDb, series, tempDir } from '../helpers.js';

const up = { __name__: 'up', job: 'api' };
const sel = [matcher('__name__', '=', 'up')];

describe('TSDB head, WAL and store', () => {
  it('rejects out-of-order samples, ignores exact duplicates and flags conflicting ones', async () => {
    const { db } = await openMemoryDb();
    expect((await db.append([{ labels: up, t: 2000, v: 1 }])).accepted).toBe(1);
    const res = await db.append([
      { labels: up, t: 1000, v: 1 },
      { labels: up, t: 2000, v: 1 },
      { labels: up, t: 2000, v: 9 },
      { labels: up, t: 3000, v: 2 },
    ]);
    expect(res.accepted).toBe(1);
    expect(res.duplicates).toBe(1);
    expect(res.rejected.map((r) => r.reason).sort()).toEqual(['duplicate_timestamp', 'out_of_order']);
    const [s] = await db.select(sel, 0, 10_000);
    expect(s!.timestamps).toEqual([2000, 3000]);
  });

  it('sorts unordered samples within one batch before checking order', async () => {
    const { db } = await openMemoryDb();
    const res = await db.append([3, 1, 2].map((i) => ({ labels: up, t: i * 1000, v: i })));
    expect(res.accepted).toBe(3);
    expect((await db.select(sel, 0, 10_000))[0]!.values).toEqual([1, 2, 3]);
  });

  it('validates labels, values and future timestamps per sample', async () => {
    const { db } = await openMemoryDb({ now: () => 1_000_000 });
    const res = await db.append([
      { labels: { __name__: '1bad' }, t: 1, v: 1 },
      { labels: { __name__: 'ok', __reserved: 'x' }, t: 1, v: 1 },
      { labels: { __name__: 'ok' }, t: 1.5, v: 1 },
      { labels: { __name__: 'ok' }, t: 1_000_000 + 60 * 60_000, v: 1 },
      { labels: { __name__: 'ok', empty: '' }, t: 1, v: 1 },
    ]);
    expect(res.accepted).toBe(1);
    expect(res.rejected.map((r) => r.reason)).toEqual(['invalid', 'invalid', 'invalid', 'too_far_in_future']);
    // empty label values are dropped, so the series has only its name
    expect(db.seriesLabels([matcher('__name__', '=', 'ok')])).toEqual([{ __name__: 'ok' }]);
  });

  it('cuts chunks at the configured size and serves queries across head and store', async () => {
    const { db, store } = await openMemoryDb({ chunkMaxSamples: 10 });
    await db.append(series(up, 0, 99_000, 1000, (_t, i) => i));
    expect((await db.stats()).headChunks).toBe(10);
    const flushed = await db.flush();
    expect(flushed).toMatchObject({ chunks: 10, samples: 100 });
    await db.append(series(up, 100_000, 104_000, 1000, (_t, i) => 100 + i));
    expect((await store.stats()).chunks).toBe(10);
    const [s] = await db.select(sel, 50_000, 102_000);
    expect(s!.timestamps[0]).toBe(50_000);
    expect(s!.values.at(-1)).toBe(102);
    expect(s!.timestamps).toHaveLength(53);
  });

  it('recovers unflushed samples from the WAL after a crash (no close)', async () => {
    const dir = tempDir();
    const store = new MemoryChunkStore();
    const first = await TSDB.open({ dir, store, fsync: 'always', now: () => 10 ** 13 });
    await first.db.append(series(up, 0, 9000, 1000, (_t, i) => i));
    await first.db.flush();
    await first.db.append(series(up, 10_000, 14_000, 1000, (_t, i) => 10 + i));
    // simulate a crash: the process dies without close(); reopen from the same dir + store
    const second = await TSDB.open({ dir, store, fsync: 'always', now: () => 10 ** 13 });
    expect(second.replay.samples).toBe(5);
    const [s] = await second.db.select(sel, 0, 20_000);
    expect(s!.values).toEqual(Array.from({ length: 15 }, (_, i) => i));
    // and appends continue with ordering enforced against recovered state
    expect((await second.db.append([{ labels: up, t: 14_000, v: 1 }])).rejected[0]?.reason).toBe(
      'duplicate_timestamp',
    );
  });

  it('does not double-count samples when the crash happens after the store write but before WAL cleanup', async () => {
    const dir = tempDir();
    const store = new MemoryChunkStore();
    const { db } = await TSDB.open({ dir, store, fsync: 'always', now: () => 10 ** 13 });
    await db.append(series(up, 0, 4000, 1000, (_t, i) => i));
    // Keep a copy of the WAL as it was before the flush, then flush. Reopening the old WAL
    // against the new store state is exactly the state after a crash between the store
    // commit and WAL segment deletion.
    const walCopy = tempDir();
    for (const f of fs.readdirSync(dir)) fs.copyFileSync(`${dir}/${f}`, `${walCopy}/${f}`);
    await db.flush();
    const reopened = await TSDB.open({ dir: walCopy, store, fsync: 'always', now: () => 10 ** 13 });
    expect(reopened.replay.skipped).toBe(5);
    const [s] = await reopened.db.select(sel, 0, 10_000);
    expect(s!.timestamps).toEqual([0, 1000, 2000, 3000, 4000]);
  });

  it('keeps chunks in the head and retries when the store write fails', async () => {
    const inner = new MemoryChunkStore();
    let fail = true;
    const flaky = Object.assign(Object.create(inner) as MemoryChunkStore, {
      writeChunks: async (chunks: readonly ChunkRecord[]) => {
        if (fail) throw new Error('db down');
        return inner.writeChunks(chunks);
      },
    });
    const { db } = await openMemoryDb({ store: flaky });
    await db.append(series(up, 0, 2000, 1000, () => 1));
    await expect(db.flush()).rejects.toThrow('db down');
    expect((await db.select(sel, 0, 10_000))[0]!.timestamps).toHaveLength(3);
    fail = false;
    expect((await db.flush()).chunks).toBe(1);
    expect((await inner.stats()).chunks).toBe(1);
    expect((await db.stats()).headChunks).toBe(0);
  });

  it('creates each new series exactly once under concurrent appends', async () => {
    const { db, store } = await openMemoryDb();
    await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        db.append([{ labels: { __name__: 'c', k: String(i % 3) }, t: 1000 + i, v: i }]),
      ),
    );
    expect((await store.stats()).series).toBe(3);
    expect(db.seriesLabels([matcher('__name__', '=', 'c')])).toHaveLength(3);
  });

  it('selects series with every matcher type via the postings index', async () => {
    const { db } = await openMemoryDb();
    await db.append([
      { labels: { __name__: 'm', env: 'prod', region: 'eu' }, t: 1, v: 1 },
      { labels: { __name__: 'm', env: 'prod', region: 'us' }, t: 1, v: 1 },
      { labels: { __name__: 'm', env: 'dev' }, t: 1, v: 1 },
    ]);
    const regions = (ms: Parameters<TSDB['seriesLabels']>[0]) =>
      db.seriesLabels(ms).map((l) => l.region ?? '-');
    expect(regions([matcher('env', '=', 'prod')])).toEqual(['eu', 'us']);
    expect(regions([matcher('__name__', '=', 'm'), matcher('region', '!=', 'eu')])).toEqual(['us', '-']);
    expect(regions([matcher('region', '=~', 'e.')])).toEqual(['eu']);
    expect(regions([matcher('__name__', '=', 'm'), matcher('region', '=', '')])).toEqual(['-']);
    expect(regions([matcher('__name__', '=', 'm'), matcher('region', '!~', 'u.|e.')])).toEqual(['-']);
    expect(db.labelValues('region')).toEqual(['eu', 'us']);
    expect(db.labelNames()).toEqual(['__name__', 'env', 'region']);
  });
});
