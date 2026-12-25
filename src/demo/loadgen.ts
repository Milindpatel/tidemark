import { formatExposition } from '../ingest/exposition.js';
import { parseDuration } from '../query/duration.js';
import { Workload } from './workload.js';

/**
 * Pushes the synthetic workload to a running tidemark.
 *
 *   npm run loadgen -- --url http://localhost:9464 --backfill 2h --interval 5s
 *
 * --backfill writes historical samples first (fast), then it keeps pushing live.
 */
function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1]! : (process.env[name.toUpperCase()] ?? fallback);
}

const url = arg('url', 'http://localhost:9464').replace(/\/$/, '');
const intervalMs = parseDuration(arg('interval', '5s'));
const backfillRaw = arg('backfill', '1h');
const backfillMs = backfillRaw === '0' ? 0 : parseDuration(backfillRaw);
const once = process.argv.includes('--once');

async function push(body: string): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      const res = await fetch(`${url}/api/v1/write`, {
        method: 'POST',
        headers: { 'content-type': 'text/plain' },
        body,
      });
      if (!res.ok) console.error(`write failed: HTTP ${res.status} ${await res.text()}`);
      return;
    } catch (err) {
      if (attempt >= 30) throw err;
      await new Promise((r) => setTimeout(r, 1000)); // server may still be starting
    }
  }
}

async function main(): Promise<void> {
  const wl = new Workload();
  const now = Date.now();
  let t = Math.floor((now - backfillMs) / intervalMs) * intervalMs;
  let batch: string[] = [];
  let pushed = 0;
  while (t <= now) {
    batch.push(formatExposition(wl.tick(t, intervalMs)));
    if (batch.length >= 60) {
      await push(batch.join(''));
      pushed += batch.length;
      batch = [];
    }
    t += intervalMs;
  }
  if (batch.length) {
    await push(batch.join(''));
    pushed += batch.length;
  }
  console.log(`backfilled ${pushed} scrapes (${backfillRaw}) into ${url}`);
  if (once) return;
  setInterval(() => {
    const ts = Math.floor(Date.now() / intervalMs) * intervalMs;
    if (ts <= t - intervalMs) return;
    t = ts + intervalMs;
    push(formatExposition(wl.tick(ts, intervalMs))).catch((err: Error) => console.error(err.message));
  }, intervalMs);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
