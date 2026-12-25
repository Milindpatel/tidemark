import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { RuleEvaluator } from './alerting/evaluator.js';
import { WebhookNotifier, type Notifier } from './alerting/notifier.js';
import { loadRulesFile, type RuleGroup } from './alerting/rules.js';
import { MemoryAlertStore, PgAlertStore, type AlertStore } from './alerting/store.js';
import { buildApp } from './api/app.js';
import { loadConfig } from './config.js';
import { Registry } from './metrics.js';
import { QueryEngine } from './query/engine.js';
import { PgChunkStore } from './tsdb/pg-store.js';
import { MemoryChunkStore, type ChunkStore } from './tsdb/store.js';
import { TSDB } from './tsdb/tsdb.js';
import { Compactor } from './worker/compactor.js';

async function main(): Promise<void> {
  const cfg = loadConfig();
  const metrics = new Registry();

  let store: ChunkStore;
  let alertStore: AlertStore;
  let dataDir = cfg.DATA_DIR;
  let pgStore: PgChunkStore | null = null;
  if (cfg.STORE === 'postgres') {
    pgStore = PgChunkStore.fromUrl(cfg.DATABASE_URL);
    store = pgStore;
    alertStore = new PgAlertStore(pgStore.pool);
  } else {
    // Memory mode is a zero-dependency demo: nothing outlives the process, so the WAL goes to a temp dir.
    store = new MemoryChunkStore();
    alertStore = new MemoryAlertStore();
    dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tidemark-'));
  }

  const { db, replay } = await TSDB.open({
    dir: path.join(dataDir, 'wal'),
    store,
    fsync: cfg.WAL_FSYNC,
    chunkMaxSamples: cfg.CHUNK_MAX_SAMPLES,
    metrics,
  });
  const engine = new QueryEngine(db, { lookbackMs: cfg.LOOKBACK_DELTA });

  let groups: RuleGroup[] = [];
  if (fs.existsSync(cfg.RULES_FILE)) groups = loadRulesFile(cfg.RULES_FILE);

  const notifyErrors = metrics.counter(
    'tidemark_notifications_failed_total',
    'Webhook deliveries that failed',
  );
  const notified = metrics.counter(
    'tidemark_notifications_sent_total',
    'Alert notifications delivered or logged',
  );
  // The logger belongs to the Fastify instance, created below; closures resolve it lazily.
  const logRef: {
    current: { info: (o: object, m: string) => void; warn: (o: object, m: string) => void } | null;
  } = {
    current: null,
  };
  const notifier: Notifier = cfg.ALERT_WEBHOOK_URL
    ? new WebhookNotifier({
        url: cfg.ALERT_WEBHOOK_URL,
        onError: (err) => {
          notifyErrors.inc();
          logRef.current?.warn({ err: err.message }, 'alert webhook delivery failed');
        },
        onDelivered: () => notified.inc(),
      })
    : {
        send: (n) => {
          notified.inc();
          logRef.current?.info(
            { status: n.status, alerts: n.alerts.map((a) => a.labels) },
            'alert notification',
          );
        },
        drain: async () => {},
      };
  const evaluator = new RuleEvaluator({
    engine,
    groups,
    store: alertStore,
    notifier,
    defaultIntervalMs: cfg.EVAL_INTERVAL,
    record: (samples) => db.append(samples),
    onError: (err) => logRef.current?.warn({ err: err.message }, 'rule evaluation failed'),
  });
  const app = await buildApp({ db, engine, metrics, evaluator, logger: { level: cfg.LOG_LEVEL } });
  const log = app.log;
  logRef.current = log;

  log.info(
    { replay, rules: groups.reduce((n, g) => n + g.rules.length, 0), store: cfg.STORE },
    'tsdb opened',
  );
  const restored = await evaluator.restore();
  log.info(restored, 'alert state restored');

  const timers: NodeJS.Timeout[] = [];
  timers.push(
    setInterval(() => {
      db.flush()
        .then((r) => r.chunks > 0 && log.debug(r, 'head flushed'))
        .catch((err: Error) => log.error({ err: err.message }, 'head flush failed; will retry'));
    }, cfg.FLUSH_INTERVAL),
  );
  if (cfg.SELF_SCRAPE_INTERVAL > 0) {
    timers.push(
      setInterval(() => {
        const t = Date.now();
        db.append(
          metrics.samples().map((s) => ({
            labels: { ...s.labels, job: 'tidemark', instance: os.hostname() },
            t,
            v: s.value,
          })),
        ).catch((err: Error) => log.warn({ err: err.message }, 'self-scrape failed'));
      }, cfg.SELF_SCRAPE_INTERVAL),
    );
  }
  if (pgStore && cfg.EMBEDDED_COMPACTOR) {
    const compactor = new Compactor(pgStore.pool, {
      workerId: `embedded-${os.hostname()}`,
      retentionMs: cfg.RETENTION,
      settleMs: cfg.COMPACTION_SETTLE,
    });
    timers.push(
      setInterval(() => {
        compactor
          .runOnce()
          .then((s) => (s.series > 0 || s.deleted > 0) && log.info(s, 'compaction run'))
          .catch((err: Error) => log.error({ err: err.message }, 'compaction failed'));
      }, cfg.COMPACTION_INTERVAL),
    );
  } else if (cfg.RETENTION > 0) {
    timers.push(
      setInterval(() => void store.deleteChunksBefore(Date.now() - cfg.RETENTION), cfg.COMPACTION_INTERVAL),
    );
  }
  evaluator.start();

  await app.listen({ port: cfg.PORT, host: cfg.HOST });

  let stopping = false;
  const shutdown = async (signal: string) => {
    if (stopping) return;
    stopping = true;
    log.info({ signal }, 'shutting down');
    evaluator.stop();
    timers.forEach(clearInterval);
    await app.close();
    await db.close({ flush: true });
    await notifier.drain();
    await store.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
