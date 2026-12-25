import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type { Labels } from '../../src/labels.js';
import { WAL, encodeSamplesRecord, encodeSeriesRecord, type WalSample } from '../../src/tsdb/wal.js';

let dir: string;
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'wal-test-'));
});
afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

function collect(wal: WAL) {
  const series: Array<[number, Labels]> = [];
  const samples: WalSample[] = [];
  const stats = wal.replay({ series: (id, l) => series.push([id, l]), samples: (s) => samples.push(...s) });
  return { series, samples, stats };
}

describe('WAL', () => {
  it('replays series and sample records in order', () => {
    const w = WAL.open(dir);
    collect(w);
    w.write([
      encodeSeriesRecord(1, { __name__: 'up' }),
      encodeSamplesRecord([{ seriesId: 1, t: 1000, v: 1 }]),
    ]);
    w.write([encodeSamplesRecord([{ seriesId: 1, t: 2000, v: 0.5 }])]);
    w.close();
    const r = collect(WAL.open(dir));
    expect(r.series).toEqual([[1, { __name__: 'up' }]]);
    expect(r.samples).toEqual([
      { seriesId: 1, t: 1000, v: 1 },
      { seriesId: 1, t: 2000, v: 0.5 },
    ]);
    expect(r.stats.truncatedBytes).toBe(0);
  });

  it('truncates a torn tail left by a crash mid-write and keeps appending cleanly', () => {
    const w = WAL.open(dir);
    collect(w);
    w.write([encodeSeriesRecord(7, { __name__: 'x' }), encodeSamplesRecord([{ seriesId: 7, t: 1, v: 1 }])]);
    w.close();
    const seg = path.join(dir, fs.readdirSync(dir)[0]!);
    const partial = encodeSamplesRecord([{ seriesId: 7, t: 2, v: 2 }]).subarray(0, 15);
    fs.appendFileSync(seg, partial);

    const w2 = WAL.open(dir);
    const r = collect(w2);
    expect(r.samples).toEqual([{ seriesId: 7, t: 1, v: 1 }]);
    expect(r.stats.truncatedBytes).toBe(15);
    w2.write([encodeSamplesRecord([{ seriesId: 7, t: 3, v: 3 }])]);
    w2.close();
    expect(collect(WAL.open(dir)).samples.map((s) => s.t)).toEqual([1, 3]);
  });

  it('stops at a record whose checksum does not match', () => {
    const w = WAL.open(dir);
    collect(w);
    w.write([encodeSamplesRecord([{ seriesId: 1, t: 1, v: 1 }])]);
    w.write([encodeSamplesRecord([{ seriesId: 1, t: 2, v: 2 }])]);
    w.close();
    const seg = path.join(dir, fs.readdirSync(dir)[0]!);
    const buf = fs.readFileSync(seg);
    buf[buf.length - 3] = buf[buf.length - 3]! ^ 0xff; // flip bits inside the second record
    fs.writeFileSync(seg, buf);
    const r = collect(WAL.open(dir));
    expect(r.samples.map((s) => s.t)).toEqual([1]);
    expect(r.stats.truncatedBytes).toBeGreaterThan(0);
  });

  it('rotates segments and deletes only the ones before a checkpoint', () => {
    const w = WAL.open(dir);
    collect(w);
    w.write([encodeSamplesRecord([{ seriesId: 1, t: 1, v: 1 }])]);
    const next = w.rotate();
    w.write([encodeSamplesRecord([{ seriesId: 1, t: 2, v: 2 }])]);
    expect(w.segments()).toHaveLength(2);
    expect(w.removeSegmentsBefore(next)).toBe(1);
    w.close();
    expect(collect(WAL.open(dir)).samples.map((s) => s.t)).toEqual([2]);
  });
});
