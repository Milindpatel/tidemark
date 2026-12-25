import { describe, expect, it } from 'vitest';
import {
  ChunkEncoder,
  chunkSampleCount,
  decodeChunk,
  encodeSamples,
  floatToBits,
} from '../../src/tsdb/gorilla.js';

function roundtrip(ts: number[], vs: number[]) {
  const enc = encodeSamples(ts, vs);
  const out = decodeChunk(enc.bytes());
  expect(out.timestamps).toEqual(ts);
  // Compare bit patterns so NaN and -0 are checked exactly.
  expect(out.values.map(floatToBits)).toEqual(vs.map(floatToBits));
  return enc;
}

/** Deterministic PRNG for fuzzing. */
function prng(seed: number) {
  let s = seed;
  return () => {
    s = (s * 1103515245 + 12345) & 0x7fffffff;
    return s / 0x7fffffff;
  };
}

describe('gorilla chunk codec', () => {
  it('round-trips a regular scrape interval with a constant value in ~2 bits per sample', () => {
    const ts = Array.from({ length: 120 }, (_, i) => 1_700_000_000_000 + i * 15_000);
    const vs = ts.map(() => 42);
    const enc = roundtrip(ts, vs);
    // header (2) + first sample (16) + first delta (4) + ~2 bits for each of the other 118
    expect(enc.sizeBytes).toBeLessThanOrEqual(2 + 16 + 4 + Math.ceil((118 * 2 + 1) / 8));
  });

  it('round-trips special float values exactly', () => {
    const vs = [
      0,
      -0,
      NaN,
      Infinity,
      -Infinity,
      Number.MIN_VALUE,
      Number.MAX_VALUE,
      -1e-300,
      1.5,
      1.5,
      0.1 + 0.2,
    ];
    const ts = vs.map((_, i) => i * 1000);
    roundtrip(ts, vs);
  });

  it('handles every delta-of-delta bucket including 64-bit fallbacks', () => {
    const deltas = [1, 1, 65, 1, 257, 1, 2049, 1, 3_000_000, 1, 64, 0 + 1, 2048, 1, 1_000_000_000];
    const ts = [0];
    for (const d of deltas) ts.push(ts[ts.length - 1]! + d);
    roundtrip(
      ts,
      ts.map((t) => t / 7),
    );
  });

  it('handles negative timestamps (pre-epoch)', () => {
    roundtrip([-5000, -4000, -10, 0, 5], [1, 2, 3, 4, 5]);
  });

  it('survives randomized fuzzing of irregular timestamps and noisy values', () => {
    const rand = prng(1234);
    for (let round = 0; round < 25; round++) {
      const n = 1 + Math.floor(rand() * 600);
      const ts: number[] = [];
      const vs: number[] = [];
      let t = Math.floor(rand() * 2 ** 40);
      let v = rand() * 1000;
      for (let i = 0; i < n; i++) {
        t += 1 + Math.floor(rand() < 0.9 ? 15_000 + (rand() - 0.5) * 200 : rand() * 10_000_000);
        v = rand() < 0.3 ? v : rand() < 0.5 ? v + rand() : rand() * 1e12 - 5e11;
        ts.push(t);
        vs.push(rand() < 0.02 ? NaN : v);
      }
      roundtrip(ts, vs);
    }
  });

  it('can be snapshotted mid-stream and keep appending', () => {
    const enc = new ChunkEncoder();
    enc.append(1000, 1);
    enc.append(2000, 2);
    const snap = enc.bytes();
    enc.append(3000, 3);
    expect(decodeChunk(snap)).toEqual({ timestamps: [1000, 2000], values: [1, 2] });
    expect(decodeChunk(enc.bytes())).toEqual({ timestamps: [1000, 2000, 3000], values: [1, 2, 3] });
    expect(chunkSampleCount(enc.bytes())).toBe(3);
    expect(enc.minT).toBe(1000);
    expect(enc.maxT).toBe(3000);
  });

  it('rejects non-increasing and non-integer timestamps', () => {
    const enc = new ChunkEncoder();
    enc.append(10, 1);
    expect(() => enc.append(10, 2)).toThrow(/strictly increasing/);
    expect(() => enc.append(5, 2)).toThrow(/strictly increasing/);
    expect(() => enc.append(11.5, 2)).toThrow(/integer/);
  });

  it('compresses a slowly increasing counter far below 16 bytes per sample', () => {
    const ts = Array.from({ length: 120 }, (_, i) => i * 15_000);
    const vs = ts.map((_, i) => 1000 + i * 37);
    const enc = roundtrip(ts, vs);
    expect(enc.sizeBytes / 120).toBeLessThan(3);
  });
});
