import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { MemoryChunkStore, type ChunkStore } from '../src/tsdb/store.js';
import { TSDB, type Sample, type TSDBOptions } from '../src/tsdb/tsdb.js';

export function tempDir(prefix = 'tidemark-test-'): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export async function openMemoryDb(
  opts: Partial<TSDBOptions> = {},
): Promise<{ db: TSDB; store: ChunkStore; dir: string }> {
  const dir = opts.dir ?? tempDir();
  const store = opts.store ?? new MemoryChunkStore();
  const { db } = await TSDB.open({ fsync: 'never', now: () => 10 ** 13, ...opts, dir, store });
  return { db, store, dir };
}

/** Builds samples for one series from a value function over [start, end] every `step` ms. */
export function series(
  labels: Record<string, string>,
  start: number,
  end: number,
  step: number,
  value: (t: number, i: number) => number,
): Sample[] {
  const out: Sample[] = [];
  for (let t = start, i = 0; t <= end; t += step, i++) out.push({ labels, t, v: value(t, i) });
  return out;
}

export const SEC = 1000;
export const MIN = 60 * SEC;
