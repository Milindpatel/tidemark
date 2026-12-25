import http from 'node:http';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { RuleEvaluator } from '../../src/alerting/evaluator.js';
import { WebhookNotifier } from '../../src/alerting/notifier.js';
import { parseRules } from '../../src/alerting/rules.js';
import { PgAlertStore } from '../../src/alerting/store.js';
import { buildApp } from '../../src/api/app.js';
import { formatExposition } from '../../src/ingest/exposition.js';
import { Registry } from '../../src/metrics.js';
import { QueryEngine } from '../../src/query/engine.js';
import type { PgChunkStore } from '../../src/tsdb/pg-store.js';
import { TSDB } from '../../src/tsdb/tsdb.js';
import { MIN, SEC, series, tempDir } from '../helpers.js';
import { freshStore } from './pg.js';

const NOW = 1_766_000_000_000; // fixed "now" (Dec 2025) for deterministic responses

let store: PgChunkStore;
let db: TSDB;
let app: FastifyInstance;
let evaluator: RuleEvaluator;
let webhook: http.Server;
const received: Array<{ status: string; alerts: Array<{ labels: Record<string, string> }> }> = [];
let notifier: WebhookNotifier;

beforeAll(async () => {
  store = await freshStore();
  webhook = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      received.push(JSON.parse(body));
      res.writeHead(received.length === 1 ? 503 : 200).end(); // first delivery fails -> retried
    });
  });
  await new Promise<void>((r) => webhook.listen(0, '127.0.0.1', r));
  const metrics = new Registry();
  ({ db } = await TSDB.open({ dir: tempDir(), store, now: () => NOW, metrics }));
  const engine = new QueryEngine(db);
  notifier = new WebhookNotifier({
    url: `http://127.0.0.1:${(webhook.address() as AddressInfo).port}/hook`,
    backoffMs: 10,
  });
  evaluator = new RuleEvaluator({
    engine,
    store: new PgAlertStore(store.pool),
    notifier,
    now: () => NOW,
    groups: parseRules({
      groups: [
        {
          name: 'api',
          rules: [
            {
              alert: 'HighErrors',
              expr: 'sum by (instance) (rate(errors_total[5m])) > 0.5',
              annotations: { summary: '{{ $labels.instance }} at {{ $value }}/s' },
            },
          ],
        },
      ],
    }),
  });
  app = await buildApp({ db, engine, metrics, evaluator, now: () => NOW });
});

afterAll(async () => {
  await app.close();
  await db.close();
  await store.close();
  await new Promise((r) => webhook.close(r));
});

describe('HTTP API', () => {
  it('ingests exposition text and reports per-sample outcomes', async () => {
    const samples = [
      ...series(
        { __name__: 'errors_total', instance: 'a' },
        NOW - 10 * MIN,
        NOW,
        15 * SEC,
        (t) => (t - NOW) / 1000 + 600,
      ),
      ...series({ __name__: 'errors_total', instance: 'b' }, NOW - 10 * MIN, NOW, 15 * SEC, () => 3),
    ];
    const res = await app.inject({
      method: 'POST',
      url: '/api/v1/write',
      headers: { 'content-type': 'text/plain' },
      payload: formatExposition(samples),
    });
    expect(res.statusCode).toBe(200);
    expect(res.json().data).toMatchObject({ accepted: samples.length, rejected: 0 });

    const dup = await app.inject({
      method: 'POST',
      url: '/api/v1/write',
      headers: { 'content-type': 'application/json' },
      payload: { samples: [{ labels: { __name__: 'errors_total', instance: 'a' }, t: NOW - MIN, v: 1 }] },
    });
    expect(dup.statusCode).toBe(400);
    expect(dup.json().data.errors[0].reason).toBe('out_of_order');
  });

  it('rejects malformed exposition text with the line number', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/api/v1/write',
      headers: { 'content-type': 'text/plain' },
      payload: 'ok 1\nbroken{ 1',
    });
    expect(res.statusCode).toBe(400);
    expect(res.json()).toMatchObject({ status: 'error', errorType: 'bad_data' });
    expect(res.json().error).toMatch(/line 2/);
  });

  it('answers instant and range queries in the Prometheus response shape', async () => {
    const instant = await app.inject(
      `/api/v1/query?query=${encodeURIComponent('rate(errors_total{instance="a"}[5m])')}`,
    );
    expect(instant.statusCode).toBe(200);
    const body = instant.json();
    expect(body.data.resultType).toBe('vector');
    expect(body.data.result[0].metric).toEqual({ instance: 'a' });
    expect(body.data.result[0].value[0]).toBe(NOW / 1000);
    expect(Number(body.data.result[0].value[1])).toBeCloseTo(1, 10);

    const range = await app.inject({
      method: 'POST',
      url: '/api/v1/query_range',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      payload: new URLSearchParams({
        query: 'sum(errors_total)',
        start: String((NOW - 2 * MIN) / 1000),
        end: new Date(NOW).toISOString(),
        step: '1m',
      }).toString(),
    });
    expect(range.statusCode).toBe(200);
    const matrix = range.json().data;
    expect(matrix.resultType).toBe('matrix');
    expect(matrix.result[0].values).toEqual([
      [(NOW - 2 * MIN) / 1000, '483'],
      [(NOW - MIN) / 1000, '543'],
      [NOW / 1000, '603'],
    ]);
  });

  it('returns structured errors for bad queries', async () => {
    const parse = await app.inject('/api/v1/query?query=sum(');
    expect(parse.statusCode).toBe(400);
    expect(parse.json().error).toMatch(/parse error/);
    const exec = await app.inject('/api/v1/query_range?query=up&start=0&end=100000&step=1ms');
    expect(exec.statusCode).toBe(422);
    expect(exec.json().errorType).toBe('execution');
    const missing = await app.inject('/api/v1/query');
    expect(missing.statusCode).toBe(400);
  });

  it('serves series and label metadata', async () => {
    const res = await app.inject(
      `/api/v1/series?${new URLSearchParams({ 'match[]': 'errors_total{instance=~"a|b"}' })}`,
    );
    expect(res.json().data).toHaveLength(2);
    expect((await app.inject('/api/v1/labels')).json().data).toEqual(['__name__', 'instance']);
    expect((await app.inject('/api/v1/label/instance/values')).json().data).toEqual(['a', 'b']);
  });

  it('evaluates rules, persists alert state and delivers webhooks with retry', async () => {
    await evaluator.evaluateAll();
    await notifier.drain();
    const alerts = (await app.inject('/api/v1/alerts')).json().data.alerts;
    expect(alerts).toHaveLength(1);
    expect(alerts[0]).toMatchObject({ state: 'firing', labels: { alertname: 'HighErrors', instance: 'a' } });
    expect(alerts[0].annotations.summary).toMatch(/^a at 1(\.0+\d*)?\/s$/);
    expect(received).toHaveLength(2); // 503 then success
    expect(received[1]!.status).toBe('firing');
    const { rows } = await store.pool.query('SELECT state FROM alert_state');
    expect(rows).toEqual([{ state: 'firing' }]);
    const rules = (await app.inject('/api/v1/rules')).json().data.groups[0].rules[0];
    expect(rules).toMatchObject({ name: 'HighErrors', health: 'ok', state: 'firing' });
  });

  it('flushes on demand and exposes TSDB stats and self-metrics', async () => {
    const flush = await app.inject({ method: 'POST', url: '/api/v1/admin/flush' });
    expect(flush.json().data.chunks).toBeGreaterThan(0);
    const stats = (await app.inject('/api/v1/status/tsdb')).json().data;
    expect(stats.store.chunks).toBeGreaterThan(0);
    expect(stats.headChunks).toBe(0);
    const metrics = await app.inject('/metrics');
    expect(metrics.body).toMatch(/tidemark_samples_ingested_total \d+/);
    expect(metrics.body).toMatch(/tidemark_http_requests_total\{code="200",route="\/api\/v1\/query"\}/);
    const index = await app.inject('/');
    expect(index.headers['content-type']).toMatch(/text\/html/);
  });
});
