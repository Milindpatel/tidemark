import { beforeAll, describe, expect, it } from 'vitest';
import { QueryEngine, type InstantResult } from '../../src/query/engine.js';
import { bucketQuantile } from '../../src/query/functions.js';
import type { TSDB } from '../../src/tsdb/tsdb.js';
import { MIN, SEC, openMemoryDb, series } from '../helpers.js';

let db: TSDB;
let engine: QueryEngine;

const T = 600 * SEC; // evaluation time used by most tests

beforeAll(async () => {
  ({ db } = await openMemoryDb());
  engine = new QueryEngine(db);
  // Counter growing by exactly 1/s, scraped every 15s, for two jobs.
  await db.append([
    ...series({ __name__: 'reqs_total', job: 'api', instance: 'a' }, 0, T, 15 * SEC, (t) => t / 1000),
    ...series({ __name__: 'reqs_total', job: 'api', instance: 'b' }, 0, T, 15 * SEC, (t) => (3 * t) / 1000),
    ...series({ __name__: 'reqs_total', job: 'web', instance: 'c' }, 0, T, 15 * SEC, (t) => (2 * t) / 1000),
    ...series({ __name__: 'errors_total', job: 'api', instance: 'a' }, 0, T, 15 * SEC, (t) => t / 10_000),
    ...series({ __name__: 'errors_total', job: 'api', instance: 'b' }, 0, T, 15 * SEC, () => 0),
    // Counter with a reset: 0, 10, 20, 5, 15
    ...[0, 10, 20, 5, 15].map((v, i) => ({ labels: { __name__: 'resetting_total' }, t: i * 15 * SEC, v })),
    ...series({ __name__: 'temp', room: 'lab' }, 0, T, 60 * SEC, (_t, i) => 20 + i),
    // A series that stopped reporting 10 minutes before T: should be stale at T.
    ...series({ __name__: 'temp', room: 'attic' }, 0, 0, 60 * SEC, () => 5),
    // Cumulative histogram buckets
    { labels: { __name__: 'lat_bucket', le: '0.1' }, t: T, v: 50 },
    { labels: { __name__: 'lat_bucket', le: '0.5' }, t: T, v: 90 },
    { labels: { __name__: 'lat_bucket', le: '1' }, t: T, v: 100 },
    { labels: { __name__: 'lat_bucket', le: '+Inf' }, t: T, v: 100 },
  ]);
});

async function vec(q: string, t = T): Promise<Array<{ labels: Record<string, string>; v: number }>> {
  const r = await engine.instant(q, t);
  if (r.resultType !== 'vector') throw new Error(`expected vector, got ${r.resultType}`);
  return r.result
    .map((s) => ({ labels: { ...s.labels }, v: s.v }))
    .sort((a, b) => JSON.stringify(a.labels).localeCompare(JSON.stringify(b.labels)));
}

async function scalar(q: string, t = T): Promise<number> {
  const r: InstantResult = await engine.instant(q, t);
  if (r.resultType !== 'scalar') throw new Error('expected scalar');
  return r.result.v;
}

describe('query engine', () => {
  it('evaluates instant selectors with lookback and staleness', async () => {
    expect(await vec('temp')).toEqual([{ labels: { __name__: 'temp', room: 'lab' }, v: 30 }]);
    // 30s after the last lab sample the value is still visible (within 5m lookback)
    expect((await vec('temp', T + 30 * SEC))[0]!.v).toBe(30);
    expect(await vec('temp', T + 6 * MIN)).toEqual([]);
  });

  it('computes rate() exactly for a perfectly linear counter', async () => {
    const r = await vec('rate(reqs_total{job="api"}[5m])');
    expect(r.map((s) => s.v)).toEqual([1, 3]);
    expect(r[0]!.labels).toEqual({ job: 'api', instance: 'a' }); // metric name dropped
  });

  it('compensates counter resets in increase() and extrapolates to the window', async () => {
    const [s] = await vec('increase(resetting_total[1m])', 60 * SEC);
    expect(s!.v).toBeCloseTo(100 / 3, 10);
    const [ir] = await vec('irate(resetting_total[1m])', 60 * SEC);
    expect(ir!.v).toBeCloseTo(10 / 15, 10);
  });

  it('aggregates by and without labels', async () => {
    expect(await vec('sum by (job) (rate(reqs_total[5m]))')).toEqual([
      { labels: { job: 'api' }, v: 4 },
      { labels: { job: 'web' }, v: 2 },
    ]);
    expect(await vec('sum without (instance) (rate(reqs_total[5m]))')).toEqual([
      { labels: { job: 'api' }, v: 4 },
      { labels: { job: 'web' }, v: 2 },
    ]);
    expect((await vec('count(reqs_total)'))[0]!.v).toBe(3);
    expect((await vec('avg(rate(reqs_total[5m]))'))[0]!.v).toBe(2);
    expect((await vec('max(rate(reqs_total[5m]))'))[0]!.v).toBe(3);
    expect((await vec('stddev(rate(reqs_total[5m]))'))[0]!.v).toBeCloseTo(Math.sqrt(2 / 3), 10);
  });

  it('keeps original labels for topk/bottomk', async () => {
    const top = await vec('topk(1, rate(reqs_total[5m]))');
    expect(top).toEqual([{ labels: { job: 'api', instance: 'b' }, v: 3 }]);
    const bottom = await vec('bottomk(2, reqs_total)');
    expect(bottom.map((s) => s.labels.instance)).toEqual(['a', 'c']);
  });

  it('matches vectors one-to-one for arithmetic, with on() and ignoring()', async () => {
    const ratio = await vec('rate(errors_total[5m]) / rate(reqs_total[5m])');
    expect(ratio).toEqual([
      { labels: { job: 'api', instance: 'a' }, v: 0.1 },
      { labels: { job: 'api', instance: 'b' }, v: 0 },
    ]);
    const byJob = await vec(
      'sum by (job) (rate(errors_total[5m])) / on(job) sum by (job) (rate(reqs_total[5m]))',
    );
    expect(byJob).toEqual([{ labels: { job: 'api' }, v: 0.1 / 4 }]);
  });

  it('filters with comparisons and returns 0/1 with bool', async () => {
    expect((await vec('rate(reqs_total[5m]) > 1.5')).map((s) => s.labels.instance)).toEqual(['b', 'c']);
    expect((await vec('rate(reqs_total[5m]) > bool 1.5')).map((s) => s.v)).toEqual([0, 1, 1]);
    // comparison filters keep the metric name and the lhs value
    expect(await vec('temp > 25')).toEqual([{ labels: { __name__: 'temp', room: 'lab' }, v: 30 }]);
    expect(await scalar('2 > bool 1')).toBe(1);
  });

  it('supports and / or / unless', async () => {
    const and = await vec('reqs_total and errors_total');
    expect(and.map((s) => s.labels.instance)).toEqual(['a', 'b']);
    const unless = await vec('reqs_total unless errors_total');
    expect(unless.map((s) => s.labels.instance)).toEqual(['c']);
    const or = await vec('errors_total or reqs_total');
    expect(or).toHaveLength(3);
  });

  it('rejects many-to-many matches', async () => {
    await expect(engine.instant('reqs_total / on(job) errors_total', T)).rejects.toThrow(/many-to-many/);
  });

  it('computes histogram_quantile with linear interpolation', async () => {
    expect((await vec('histogram_quantile(0.5, lat_bucket)'))[0]!.v).toBeCloseTo(0.1);
    expect((await vec('histogram_quantile(0.9, lat_bucket)'))[0]!.v).toBeCloseTo(0.5);
    expect((await vec('histogram_quantile(0.95, lat_bucket)'))[0]!.v).toBeCloseTo(0.75);
    expect(bucketQuantile(0.5, [{ upper: 1, count: 5 }])).toBeNaN(); // needs +Inf bucket
    expect(
      bucketQuantile(0.99, [
        { upper: 1, count: 0 },
        { upper: Infinity, count: 10 },
      ]),
    ).toBe(1);
  });

  it('evaluates over_time functions, math and clamp', async () => {
    expect((await vec('avg_over_time(temp{room="lab"}[3m])'))[0]!.v).toBe(29); // samples 28,29,30
    expect((await vec('max_over_time(temp{room="lab"}[10m])'))[0]!.v).toBe(30);
    expect((await vec('count_over_time(temp{room="lab"}[10m])'))[0]!.v).toBe(10);
    expect((await vec('last_over_time(temp{room="lab"}[10m])'))[0]!.labels.__name__).toBe('temp');
    expect((await vec('clamp_max(temp, 25)'))[0]!.v).toBe(25);
    expect((await vec('abs(-temp)'))[0]!.v).toBe(30);
    expect((await vec('temp{room="lab"} ^ 2 % 7'))[0]!.v).toBe(900 % 7);
  });

  it('supports offset, time(), scalar() and vector()', async () => {
    expect((await vec('temp offset 5m'))[0]!.v).toBe(25);
    expect(await scalar('time()')).toBe(600);
    expect(await scalar('scalar(sum(rate(reqs_total[5m])))')).toBe(6);
    expect(await vec('vector(1) + 1')).toEqual([{ labels: {}, v: 2 }]);
  });

  it('absent() yields labels from equality matchers when nothing matches', async () => {
    expect(await vec('absent(nonexistent{job="x", env=~"p.*"})')).toEqual([{ labels: { job: 'x' }, v: 1 }]);
    expect(await vec('absent(temp)')).toEqual([]);
  });

  it('evaluates range queries step by step', async () => {
    const r = await engine.range('sum(rate(reqs_total[5m]))', 5 * MIN, 10 * MIN, MIN);
    expect(r.result).toHaveLength(1);
    expect(r.result[0]!.points.map(([t]) => t)).toEqual([5, 6, 7, 8, 9, 10].map((m) => m * MIN));
    for (const [, v] of r.result[0]!.points) expect(v).toBeCloseTo(6, 10);
    const scalarRange = await engine.range('1 + 1', 0, MIN, 30 * SEC);
    expect(scalarRange.result[0]!.points).toEqual([
      [0, 2],
      [30_000, 2],
      [60_000, 2],
    ]);
  });

  it('enforces resolution limits', async () => {
    await expect(engine.range('temp', 0, 10 ** 9, 1)).rejects.toThrow(/maximum resolution/);
  });
});
