import os from 'node:os';
import { loadConfig } from '../config.js';
import { PgChunkStore } from '../tsdb/pg-store.js';
import { Compactor } from './compactor.js';

/**
 * Standalone maintenance worker. Run as many replicas as you like: work is
 * partitioned per series with FOR UPDATE SKIP LOCKED.
 */
async function main(): Promise<void> {
  const cfg = loadConfig();
  const store = PgChunkStore.fromUrl(cfg.DATABASE_URL, 4);
  await store.init();
  const workerId = `${os.hostname()}-${process.pid}`;
  const compactor = new Compactor(store.pool, {
    workerId,
    retentionMs: cfg.RETENTION,
    settleMs: cfg.COMPACTION_SETTLE,
  });
  let stopping = false;
  const tick = async () => {
    try {
      const stats = await compactor.runOnce();
      if (stats.series > 0 || stats.deleted > 0)
        console.log(JSON.stringify({ workerId, ...stats, msg: 'compaction run' }));
    } catch (err) {
      console.error(JSON.stringify({ workerId, err: (err as Error).message, msg: 'compaction failed' }));
    }
  };
  console.log(JSON.stringify({ workerId, intervalMs: cfg.COMPACTION_INTERVAL, msg: 'worker started' }));
  await tick();
  const timer = setInterval(() => void tick(), cfg.COMPACTION_INTERVAL);
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    clearInterval(timer);
    await store.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void stop());
  process.on('SIGTERM', () => void stop());
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
