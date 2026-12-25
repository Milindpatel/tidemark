import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { QueryEngine } from '../query/engine.js';
import { MemoryChunkStore } from '../tsdb/store.js';
import { TSDB } from '../tsdb/tsdb.js';
import { Workload } from './workload.js';

/** Ingests N hours of the demo workload into an in-memory TSDB and reports compression and speed. */
async function main(): Promise<void> {
  const hours = Number(process.argv[2] ?? 6);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tidemark-bench-'));
  const store = new MemoryChunkStore();
  const end = Date.UTC(2026, 0, 1);
  const start = end - hours * 3_600_000;
  const { db } = await TSDB.open({ dir, store, fsync: 'never', now: () => end });
  const wl = new Workload(7);
  const step = 15_000;
  let samples = 0;
  const t0 = performance.now();
  for (let t = start; t <= end; t += step) {
    const batch = wl.tick(t, step);
    samples += batch.length;
    await db.append(batch);
  }
  const ingestMs = performance.now() - t0;
  await db.flush();
  const stats = await store.stats();
  const engine = new QueryEngine(db);
  const q0 = performance.now();
  const res = await engine.range(
    'histogram_quantile(0.99, sum by (service, le) (rate(http_request_duration_seconds_bucket[5m])))',
    start,
    end,
    60_000,
  );
  const queryMs = performance.now() - q0;
  console.log(
    JSON.stringify(
      {
        hours,
        series: stats.series,
        samples,
        ingestSamplesPerSec: Math.round(samples / (ingestMs / 1000)),
        storedBytes: stats.bytes,
        bytesPerSample: Number((stats.bytes / samples).toFixed(3)),
        rawBytesPerSample: 16,
        compressionRatio: Number(((samples * 16) / stats.bytes).toFixed(1)),
        p99QueryMs: Math.round(queryMs),
        p99QuerySamplesLoaded: res.stats.samplesLoaded,
      },
      null,
      2,
    ),
  );
  await db.close({ flush: false });
  fs.rmSync(dir, { recursive: true, force: true });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
