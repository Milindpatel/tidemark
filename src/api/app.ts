import fs from 'node:fs';
import Fastify, { type FastifyInstance, type FastifyRequest } from 'fastify';
import type { RuleEvaluator } from '../alerting/evaluator.js';
import { TidemarkError, ValidationError } from '../errors.js';
import { parseExposition } from '../ingest/exposition.js';
import type { Labels } from '../labels.js';
import type { Registry } from '../metrics.js';
import { isDuration, parseDuration } from '../query/duration.js';
import type { QueryEngine } from '../query/engine.js';
import { parseQuery } from '../query/parser.js';
import type { Sample, TSDB } from '../tsdb/tsdb.js';

export interface AppDeps {
  db: TSDB;
  engine: QueryEngine;
  metrics: Registry;
  evaluator?: RuleEvaluator;
  now?: () => number;
  logger?: boolean | { level: string };
  maxBodyBytes?: number;
}

/** Prometheus-API timestamp: unix seconds (may be fractional) or RFC 3339. Returns ms. */
export function parseTime(input: unknown, fallback: number, name: string): number {
  if (input === undefined || input === '') return fallback;
  if (typeof input !== 'string') throw new ValidationError(`${name} must be a string`);
  if (/^-?\d+(\.\d+)?$/.test(input)) return Math.round(Number(input) * 1000);
  const t = Date.parse(input);
  if (Number.isNaN(t)) throw new ValidationError(`invalid ${name} "${input}"`);
  return t;
}

export function parseStep(input: unknown): number {
  if (typeof input !== 'string' || input === '') throw new ValidationError('missing step');
  if (isDuration(input)) return parseDuration(input);
  const n = Number(input);
  if (!(n > 0)) throw new ValidationError(`invalid step "${input}"`);
  return Math.round(n * 1000);
}

export function formatValue(v: number): string {
  if (Number.isNaN(v)) return 'NaN';
  if (v === Infinity) return '+Inf';
  if (v === -Infinity) return '-Inf';
  return String(v);
}

function metric(labels: Labels): Record<string, string> {
  return { ...labels };
}

type Params = Record<string, string | string[] | undefined>;

function params(req: FastifyRequest): Params {
  const q = (req.query ?? {}) as Params;
  const b = req.method === 'POST' && req.body && typeof req.body === 'object' ? (req.body as Params) : {};
  return { ...q, ...b };
}

function single(p: Params, name: string): string | undefined {
  const v = p[name];
  return Array.isArray(v) ? v[0] : v;
}

function list(p: Params, name: string): string[] {
  const v = p[name] ?? p[name.replace('[]', '')];
  if (v === undefined) return [];
  return Array.isArray(v) ? v : [v];
}

const jsonSampleSchema = (body: unknown, now: number): Sample[] => {
  if (!body || typeof body !== 'object' || !Array.isArray((body as { samples?: unknown }).samples)) {
    throw new ValidationError('JSON body must be {"samples": [{"labels": {...}, "t": <ms>, "v": <number>}]}');
  }
  return (body as { samples: unknown[] }).samples.map((raw, i) => {
    const s = raw as { labels?: unknown; t?: unknown; v?: unknown };
    if (!s || typeof s.labels !== 'object' || s.labels === null)
      throw new ValidationError(`samples[${i}].labels required`);
    const v = typeof s.v === 'string' ? Number(s.v) : s.v;
    if (typeof v !== 'number') throw new ValidationError(`samples[${i}].v must be a number`);
    const t = s.t === undefined ? now : s.t;
    if (typeof t !== 'number') throw new ValidationError(`samples[${i}].t must be a number (ms)`);
    return { labels: s.labels as Record<string, string>, t, v };
  });
};

export async function buildApp(deps: AppDeps): Promise<FastifyInstance> {
  const now = deps.now ?? Date.now;
  const app = Fastify({
    logger: deps.logger ?? false,
    bodyLimit: deps.maxBodyBytes ?? 16 * 1024 * 1024,
    routerOptions: { ignoreTrailingSlash: true },
  });
  const httpRequests = deps.metrics.counter(
    'tidemark_http_requests_total',
    'HTTP requests by route and status',
  );

  app.addContentTypeParser('text/plain', { parseAs: 'string' }, (_req, body, done) => done(null, body));
  app.addContentTypeParser('application/x-www-form-urlencoded', { parseAs: 'string' }, (_req, body, done) => {
    const out: Params = {};
    for (const [k, v] of new URLSearchParams(body as string)) {
      const prev = out[k];
      out[k] = prev === undefined ? v : Array.isArray(prev) ? [...prev, v] : [prev, v];
    }
    done(null, out);
  });

  app.addHook('onResponse', async (req, reply) => {
    httpRequests.inc({ route: req.routeOptions.url ?? 'unmatched', code: String(reply.statusCode) });
  });

  app.setErrorHandler((err, _req, reply) => {
    if (err instanceof TidemarkError) {
      return reply.status(err.status).send({ status: 'error', errorType: err.errorType, error: err.message });
    }
    const e = err as { statusCode?: number; message?: string };
    if (e.statusCode && e.statusCode < 500) {
      return reply.status(e.statusCode).send({ status: 'error', errorType: 'bad_data', error: e.message });
    }
    app.log.error(err);
    return reply.status(500).send({ status: 'error', errorType: 'internal', error: 'internal server error' });
  });

  // ---- ingestion ----
  app.post('/api/v1/write', async (req, reply) => {
    const t = now();
    const ct = String(req.headers['content-type'] ?? '');
    let samples: Sample[];
    if (ct.startsWith('application/json')) samples = jsonSampleSchema(req.body, t);
    else if (typeof req.body === 'string') samples = parseExposition(req.body, t);
    else throw new ValidationError('send text/plain exposition format or application/json');
    const res = await deps.db.append(samples);
    const body = {
      status: res.rejected.length > 0 && res.accepted === 0 && res.duplicates === 0 ? 'error' : 'success',
      data: {
        accepted: res.accepted,
        duplicates: res.duplicates,
        rejected: res.rejected.length,
        errors: res.rejected.slice(0, 10),
      },
    };
    return reply.status(body.status === 'error' ? 400 : 200).send(body);
  });

  // ---- queries (Prometheus HTTP API compatible response shapes) ----
  const instant = async (req: FastifyRequest) => {
    const p = params(req);
    const query = single(p, 'query');
    if (!query) throw new ValidationError('missing query parameter');
    const t = parseTime(single(p, 'time'), now(), 'time');
    const res = await deps.engine.instant(query, t);
    const result =
      res.resultType === 'scalar'
        ? [res.result.t / 1000, formatValue(res.result.v)]
        : res.result.map((s) => ({ metric: metric(s.labels), value: [s.t / 1000, formatValue(s.v)] }));
    return { status: 'success', data: { resultType: res.resultType, result }, stats: res.stats };
  };
  app.get('/api/v1/query', instant);
  app.post('/api/v1/query', instant);

  const range = async (req: FastifyRequest) => {
    const p = params(req);
    const query = single(p, 'query');
    if (!query) throw new ValidationError('missing query parameter');
    const end = parseTime(single(p, 'end'), now(), 'end');
    const start = parseTime(single(p, 'start'), end - 60 * 60_000, 'start');
    const step = parseStep(single(p, 'step') ?? '15s');
    const res = await deps.engine.range(query, start, end, step);
    return {
      status: 'success',
      data: {
        resultType: 'matrix',
        result: res.result.map((s) => ({
          metric: metric(s.labels),
          values: s.points.map(([t, v]) => [t / 1000, formatValue(v)]),
        })),
      },
      stats: res.stats,
    };
  };
  app.get('/api/v1/query_range', range);
  app.post('/api/v1/query_range', range);

  // ---- metadata ----
  const seriesRoute = async (req: FastifyRequest) => {
    const p = params(req);
    const matches = list(p, 'match[]');
    if (matches.length === 0) throw new ValidationError('at least one match[] selector is required');
    const seen = new Map<string, Labels>();
    for (const m of matches) {
      const expr = parseQuery(m);
      if (expr.kind !== 'vector') throw new ValidationError(`match[] must be a vector selector: ${m}`);
      for (const labels of deps.db.seriesLabels(expr.matchers)) seen.set(JSON.stringify(labels), labels);
    }
    return { status: 'success', data: [...seen.values()] };
  };
  app.get('/api/v1/series', seriesRoute);
  app.post('/api/v1/series', seriesRoute);
  app.get('/api/v1/labels', async () => ({ status: 'success', data: deps.db.labelNames() }));
  app.get<{ Params: { name: string } }>('/api/v1/label/:name/values', async (req) => ({
    status: 'success',
    data: deps.db.labelValues(req.params.name),
  }));

  // ---- alerting ----
  app.get('/api/v1/alerts', async () => ({
    status: 'success',
    data: {
      alerts: (deps.evaluator?.alerts() ?? []).map((a) => ({
        labels: a.labels,
        annotations: a.annotations,
        state: a.state,
        activeAt: new Date(a.activeAt).toISOString(),
        firedAt: a.firedAt ? new Date(a.firedAt).toISOString() : null,
        resolvedAt: a.resolvedAt ? new Date(a.resolvedAt).toISOString() : null,
        value: formatValue(a.value),
      })),
    },
  }));
  app.get('/api/v1/rules', async () => ({
    status: 'success',
    data: { groups: deps.evaluator?.rules() ?? [] },
  }));

  // ---- operations ----
  app.get('/api/v1/status/tsdb', async () => ({ status: 'success', data: await deps.db.stats() }));
  app.post('/api/v1/admin/flush', async () => ({ status: 'success', data: await deps.db.flush() }));
  app.get('/metrics', async (_req, reply) =>
    reply.type('text/plain; version=0.0.4').send(deps.metrics.exposition()),
  );
  app.get('/healthz', async () => ({ status: 'ok' }));

  // ---- dashboard ----
  const indexPath = new URL('../../public/index.html', import.meta.url);
  app.get('/', async (_req, reply) => {
    const html = fs.existsSync(indexPath) ? fs.readFileSync(indexPath, 'utf8') : '<h1>tidemark</h1>';
    return reply.type('text/html; charset=utf-8').send(html);
  });

  return app;
}
