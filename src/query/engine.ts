import { QueryExecutionError } from '../errors.js';
import { METRIC_NAME, dropName, keepOnly, seriesKey, signature, without, type Labels } from '../labels.js';
import type { Matcher } from '../tsdb/postings.js';
import type { SeriesData } from '../tsdb/tsdb.js';
import {
  isComparison,
  isSetOp,
  walk,
  type Aggregation,
  type ArithOp,
  type Binary,
  type Call,
  type CmpOp,
  type Expr,
  type MatrixSelector,
  type VectorSelector,
} from './ast.js';
import {
  bucketQuantile,
  extrapolatedRate,
  instantRate,
  overTime,
  quantile,
  type Window,
} from './functions.js';
import { parseQuery } from './parser.js';

/** Anything that can serve raw samples for a selector. Implemented by TSDB. */
export interface Queryable {
  select(matchers: readonly Matcher[], minT: number, maxT: number): Promise<SeriesData[]>;
}

export interface EngineOptions {
  /** How far back an instant selector looks for the latest sample. */
  lookbackMs?: number;
  maxPointsPerSeries?: number;
  maxSamplesLoaded?: number;
}

export interface VectorSample {
  labels: Labels;
  v: number;
}

type Value =
  | { type: 'scalar'; v: number }
  | { type: 'vector'; samples: VectorSample[] }
  | { type: 'matrix'; series: Array<{ labels: Labels } & Window> };

export type InstantResult =
  | { resultType: 'vector'; result: Array<{ labels: Labels; t: number; v: number }> }
  | { resultType: 'scalar'; result: { t: number; v: number } };

export interface RangeResult {
  resultType: 'matrix';
  result: Array<{ labels: Labels; points: Array<[number, number]> }>;
}

export interface QueryStats {
  seriesLoaded: number;
  samplesLoaded: number;
  steps: number;
  durationMs: number;
}

function upperBound(ts: readonly number[], x: number): number {
  let lo = 0;
  let hi = ts.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (ts[mid]! <= x) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function arith(op: ArithOp, a: number, b: number): number {
  switch (op) {
    case '+':
      return a + b;
    case '-':
      return a - b;
    case '*':
      return a * b;
    case '/':
      return a / b;
    case '%':
      return a % b;
    case '^':
      return a ** b;
  }
}

function compare(op: CmpOp, a: number, b: number): boolean {
  switch (op) {
    case '==':
      return a === b;
    case '!=':
      return a !== b;
    case '>':
      return a > b;
    case '<':
      return a < b;
    case '>=':
      return a >= b;
    case '<=':
      return a <= b;
  }
}

const MATH: Record<string, (v: number) => number> = {
  abs: Math.abs,
  ceil: Math.ceil,
  floor: Math.floor,
  round: (v) => Math.floor(v + 0.5),
  sqrt: Math.sqrt,
  exp: Math.exp,
  ln: Math.log,
  log2: Math.log2,
  log10: Math.log10,
};

/** Data fetched once per query for every selector node, then sliced per step. */
type Prefetched = Map<VectorSelector, SeriesData[]>;

class Evaluation {
  constructor(
    private readonly data: Prefetched,
    private readonly lookbackMs: number,
  ) {}

  eval(e: Expr, t: number): Value {
    switch (e.kind) {
      case 'number':
        return { type: 'scalar', v: e.value };
      case 'vector':
        return { type: 'vector', samples: this.instantSelector(e, t) };
      case 'matrix':
        return { type: 'matrix', series: this.rangeSelector(e, t) };
      case 'unary': {
        const v = this.eval(e.expr, t);
        if (v.type === 'scalar') return { type: 'scalar', v: -v.v };
        if (v.type === 'vector') {
          return { type: 'vector', samples: v.samples.map((s) => ({ labels: dropName(s.labels), v: -s.v })) };
        }
        throw new QueryExecutionError('unary minus on range vector');
      }
      case 'binary':
        return this.binary(e, t);
      case 'agg':
        return { type: 'vector', samples: this.aggregate(e, t) };
      case 'call':
        return this.call(e, t);
    }
  }

  private instantSelector(sel: VectorSelector, t: number): VectorSample[] {
    const at = t - sel.offsetMs;
    const out: VectorSample[] = [];
    for (const s of this.data.get(sel) ?? []) {
      const idx = upperBound(s.timestamps, at) - 1;
      if (idx < 0) continue;
      if (s.timestamps[idx]! <= at - this.lookbackMs) continue;
      out.push({ labels: s.labels, v: s.values[idx]! });
    }
    return out;
  }

  private rangeSelector(m: MatrixSelector, t: number): Array<{ labels: Labels } & Window> {
    const at = t - m.selector.offsetMs;
    const out: Array<{ labels: Labels } & Window> = [];
    for (const s of this.data.get(m.selector) ?? []) {
      // Left-open window (at - range, at], as in Prometheus 3.
      const lo = upperBound(s.timestamps, at - m.rangeMs);
      const hi = upperBound(s.timestamps, at);
      if (hi > lo) out.push({ labels: s.labels, ts: s.timestamps, vs: s.values, lo, hi });
    }
    return out;
  }

  private scalarArg(e: Expr, t: number): number {
    const v = this.eval(e, t);
    if (v.type !== 'scalar') throw new QueryExecutionError('expected scalar argument');
    return v.v;
  }

  private vectorArg(e: Expr, t: number): VectorSample[] {
    const v = this.eval(e, t);
    if (v.type !== 'vector') throw new QueryExecutionError('expected instant vector argument');
    return v.samples;
  }

  private call(e: Call, t: number): Value {
    const f = e.func;
    switch (f) {
      case 'time':
        return { type: 'scalar', v: t / 1000 };
      case 'vector':
        return { type: 'vector', samples: [{ labels: {}, v: this.scalarArg(e.args[0]!, t) }] };
      case 'scalar': {
        const v = this.vectorArg(e.args[0]!, t);
        return { type: 'scalar', v: v.length === 1 ? v[0]!.v : NaN };
      }
      case 'timestamp': {
        // Sample timestamps of the selected samples, in seconds.
        const arg = e.args[0]!;
        if (arg.kind !== 'vector') {
          return {
            type: 'vector',
            samples: this.vectorArg(arg, t).map((s) => ({ labels: dropName(s.labels), v: t / 1000 })),
          };
        }
        const at = t - arg.offsetMs;
        const out: VectorSample[] = [];
        for (const s of this.data.get(arg) ?? []) {
          const idx = upperBound(s.timestamps, at) - 1;
          if (idx < 0 || s.timestamps[idx]! <= at - this.lookbackMs) continue;
          out.push({ labels: dropName(s.labels), v: s.timestamps[idx]! / 1000 });
        }
        return { type: 'vector', samples: out };
      }
      case 'absent': {
        if (this.vectorArg(e.args[0]!, t).length > 0) return { type: 'vector', samples: [] };
        const arg = e.args[0]!;
        const labels: Record<string, string> = {};
        if (arg.kind === 'vector') {
          for (const m of arg.matchers) if (m.op === '=' && m.name !== METRIC_NAME) labels[m.name] = m.value;
        }
        return { type: 'vector', samples: [{ labels, v: 1 }] };
      }
      case 'histogram_quantile':
        return { type: 'vector', samples: this.histogramQuantile(e, t) };
      case 'clamp':
      case 'clamp_min':
      case 'clamp_max': {
        const v = this.vectorArg(e.args[0]!, t);
        const a = this.scalarArg(e.args[1]!, t);
        const b = f === 'clamp' ? this.scalarArg(e.args[2]!, t) : NaN;
        const fn =
          f === 'clamp_min'
            ? (x: number) => Math.max(x, a)
            : f === 'clamp_max'
              ? (x: number) => Math.min(x, a)
              : (x: number) => Math.min(Math.max(x, a), b);
        if (f === 'clamp' && a > b) return { type: 'vector', samples: [] };
        return { type: 'vector', samples: v.map((s) => ({ labels: dropName(s.labels), v: fn(s.v) })) };
      }
    }
    const math = MATH[f];
    if (math) {
      return {
        type: 'vector',
        samples: this.vectorArg(e.args[0]!, t).map((s) => ({ labels: dropName(s.labels), v: math(s.v) })),
      };
    }
    // Range-vector functions.
    const m = e.args[0]!;
    if (m.kind !== 'matrix') throw new QueryExecutionError(`${f} expects a range vector selector`);
    const windows = this.rangeSelector(m, t);
    const at = t - m.selector.offsetMs;
    const out: VectorSample[] = [];
    for (const w of windows) {
      let v: number | null;
      switch (f) {
        case 'rate':
          v = extrapolatedRate(w, at - m.rangeMs, at, true, true);
          break;
        case 'increase':
          v = extrapolatedRate(w, at - m.rangeMs, at, true, false);
          break;
        case 'delta':
          v = extrapolatedRate(w, at - m.rangeMs, at, false, false);
          break;
        case 'irate':
          v = instantRate(w);
          break;
        default:
          v = overTime(f, w);
      }
      if (v === null) continue;
      out.push({ labels: f === 'last_over_time' ? w.labels : dropName(w.labels), v });
    }
    return { type: 'vector', samples: out };
  }

  private histogramQuantile(e: Call, t: number): VectorSample[] {
    const q = this.scalarArg(e.args[0]!, t);
    const groups = new Map<string, { labels: Labels; buckets: Array<{ upper: number; count: number }> }>();
    for (const s of this.vectorArg(e.args[1]!, t)) {
      const le = s.labels.le;
      if (le === undefined) continue;
      const upper = le === '+Inf' ? Infinity : Number(le);
      if (Number.isNaN(upper)) continue;
      const labels = without(s.labels, ['le', METRIC_NAME]);
      const key = seriesKey({ [METRIC_NAME]: '', ...labels });
      let g = groups.get(key);
      if (!g) groups.set(key, (g = { labels, buckets: [] }));
      g.buckets.push({ upper, count: s.v });
    }
    return [...groups.values()].map((g) => ({ labels: g.labels, v: bucketQuantile(q, g.buckets) }));
  }

  private aggregate(e: Aggregation, t: number): VectorSample[] {
    const input = this.vectorArg(e.expr, t);
    const param = e.param ? this.scalarArg(e.param, t) : NaN;
    const groups = new Map<string, { labels: Labels; members: VectorSample[] }>();
    for (const s of input) {
      const labels = e.without
        ? without(s.labels, [...e.grouping, METRIC_NAME])
        : keepOnly(s.labels, e.grouping);
      const key = signature(labels, Object.keys(labels), true);
      let g = groups.get(key);
      if (!g) groups.set(key, (g = { labels, members: [] }));
      g.members.push(s);
    }
    const out: VectorSample[] = [];
    for (const { labels, members } of groups.values()) {
      const values = members.map((m) => m.v);
      switch (e.op) {
        case 'sum':
          out.push({ labels, v: values.reduce((a, b) => a + b, 0) });
          break;
        case 'avg':
          out.push({ labels, v: values.reduce((a, b) => a + b, 0) / values.length });
          break;
        case 'min':
          out.push({ labels, v: values.reduce((a, b) => (b < a || Number.isNaN(a) ? b : a)) });
          break;
        case 'max':
          out.push({ labels, v: values.reduce((a, b) => (b > a || Number.isNaN(a) ? b : a)) });
          break;
        case 'count':
          out.push({ labels, v: values.length });
          break;
        case 'group':
          out.push({ labels, v: 1 });
          break;
        case 'stddev':
        case 'stdvar': {
          const mean = values.reduce((a, b) => a + b, 0) / values.length;
          const variance = values.reduce((a, b) => a + (b - mean) ** 2, 0) / values.length;
          out.push({ labels, v: e.op === 'stddev' ? Math.sqrt(variance) : variance });
          break;
        }
        case 'quantile':
          out.push({ labels, v: quantile(param, values) });
          break;
        case 'topk':
        case 'bottomk': {
          const k = Math.floor(param);
          if (!(k >= 1)) break;
          const sorted = [...members].sort((a, b) => (e.op === 'topk' ? b.v - a.v : a.v - b.v));
          for (const m of sorted.slice(0, k)) out.push(m); // topk keeps the original labels
          break;
        }
      }
    }
    return out;
  }

  private binary(e: Binary, t: number): Value {
    const l = this.eval(e.lhs, t);
    const r = this.eval(e.rhs, t);
    if (l.type === 'matrix' || r.type === 'matrix')
      throw new QueryExecutionError('range vector in binary op');
    const op = e.op;
    if (l.type === 'scalar' && r.type === 'scalar') {
      if (isComparison(op)) return { type: 'scalar', v: compare(op, l.v, r.v) ? 1 : 0 };
      return { type: 'scalar', v: arith(op as ArithOp, l.v, r.v) };
    }
    if (l.type === 'vector' && r.type === 'vector') {
      return { type: 'vector', samples: this.vectorVector(e, l.samples, r.samples) };
    }
    // vector <op> scalar or scalar <op> vector
    const vec = l.type === 'vector' ? l.samples : (r as { samples: VectorSample[] }).samples;
    const scalar = l.type === 'scalar' ? l.v : (r as { v: number }).v;
    const scalarLeft = l.type === 'scalar';
    const out: VectorSample[] = [];
    for (const s of vec) {
      const a = scalarLeft ? scalar : s.v;
      const b = scalarLeft ? s.v : scalar;
      if (isComparison(op)) {
        const keep = compare(op, a, b);
        if (e.bool) out.push({ labels: dropName(s.labels), v: keep ? 1 : 0 });
        else if (keep) out.push(s);
      } else {
        out.push({ labels: dropName(s.labels), v: arith(op as ArithOp, a, b) });
      }
    }
    return { type: 'vector', samples: out };
  }

  private matchSig(labels: Labels, e: Binary): string {
    if (!e.matching) return signature(labels, [], false);
    return signature(labels, e.matching.labels, e.matching.on);
  }

  private vectorVector(e: Binary, lhs: VectorSample[], rhs: VectorSample[]): VectorSample[] {
    const op = e.op;
    if (isSetOp(op)) {
      const rSigs = new Set(rhs.map((s) => this.matchSig(s.labels, e)));
      if (op === 'and') return lhs.filter((s) => rSigs.has(this.matchSig(s.labels, e)));
      if (op === 'unless') return lhs.filter((s) => !rSigs.has(this.matchSig(s.labels, e)));
      const lSigs = new Set(lhs.map((s) => this.matchSig(s.labels, e)));
      return [...lhs, ...rhs.filter((s) => !lSigs.has(this.matchSig(s.labels, e)))];
    }
    const right = new Map<string, VectorSample>();
    for (const s of rhs) {
      const sig = this.matchSig(s.labels, e);
      if (right.has(sig)) {
        throw new QueryExecutionError(
          'found duplicate series for the match group on the right-hand side; many-to-many matching is not allowed',
        );
      }
      right.set(sig, s);
    }
    const seen = new Set<string>();
    const out: VectorSample[] = [];
    for (const s of lhs) {
      const sig = this.matchSig(s.labels, e);
      const other = right.get(sig);
      if (!other) continue;
      if (seen.has(sig)) {
        throw new QueryExecutionError(
          'found duplicate series for the match group on the left-hand side; many-to-many matching is not allowed',
        );
      }
      seen.add(sig);
      let labels: Labels = s.labels;
      const dropsName = !isComparison(op) || e.bool;
      if (dropsName) labels = dropName(labels);
      if (e.matching) {
        labels = e.matching.on ? keepOnly(labels, e.matching.labels) : without(labels, e.matching.labels);
      }
      if (isComparison(op)) {
        const keep = compare(op, s.v, other.v);
        if (e.bool) out.push({ labels, v: keep ? 1 : 0 });
        else if (keep) out.push({ labels, v: s.v });
      } else {
        out.push({ labels, v: arith(op as ArithOp, s.v, other.v) });
      }
    }
    return out;
  }
}

export class QueryEngine {
  private readonly lookbackMs: number;
  private readonly maxPoints: number;
  private readonly maxSamples: number;

  constructor(
    private readonly db: Queryable,
    options: EngineOptions = {},
  ) {
    this.lookbackMs = options.lookbackMs ?? 5 * 60_000;
    this.maxPoints = options.maxPointsPerSeries ?? 11_000;
    this.maxSamples = options.maxSamplesLoaded ?? 20_000_000;
  }

  /** Loads every selector's data for the full query window up front. */
  private async prefetch(expr: Expr, start: number, end: number, stats: QueryStats): Promise<Prefetched> {
    const needs: Array<{ sel: VectorSelector; minT: number; maxT: number }> = [];
    walk(expr, (node) => {
      if (node.kind === 'matrix') {
        const s = node.selector;
        needs.push({ sel: s, minT: start - s.offsetMs - node.rangeMs, maxT: end - s.offsetMs });
      }
    });
    walk(expr, (node) => {
      if (node.kind === 'vector' && !needs.some((n) => n.sel === node)) {
        needs.push({ sel: node, minT: start - node.offsetMs - this.lookbackMs, maxT: end - node.offsetMs });
      }
    });
    const data: Prefetched = new Map();
    await Promise.all(
      needs.map(async ({ sel, minT, maxT }) => {
        const series = await this.db.select(sel.matchers, minT, maxT);
        data.set(sel, series);
        stats.seriesLoaded += series.length;
        for (const s of series) stats.samplesLoaded += s.timestamps.length;
      }),
    );
    if (stats.samplesLoaded > this.maxSamples) {
      throw new QueryExecutionError(
        `query would load ${stats.samplesLoaded} samples, above limit ${this.maxSamples}`,
      );
    }
    return data;
  }

  async instant(query: string | Expr, t: number): Promise<InstantResult & { stats: QueryStats }> {
    const started = performance.now();
    const expr = typeof query === 'string' ? parseQuery(query) : query;
    if (expr.type === 'matrix') {
      throw new QueryExecutionError(
        'instant query returned a range vector; wrap it in a function such as rate()',
      );
    }
    const stats: QueryStats = { seriesLoaded: 0, samplesLoaded: 0, steps: 1, durationMs: 0 };
    const data = await this.prefetch(expr, t, t, stats);
    const value = new Evaluation(data, this.lookbackMs).eval(expr, t);
    stats.durationMs = performance.now() - started;
    if (value.type === 'scalar') return { resultType: 'scalar', result: { t, v: value.v }, stats };
    if (value.type === 'vector') {
      assertUniqueLabels(value.samples);
      return {
        resultType: 'vector',
        result: value.samples.map((s) => ({ labels: s.labels, t, v: s.v })),
        stats,
      };
    }
    throw new QueryExecutionError('unexpected range vector result');
  }

  async range(
    query: string | Expr,
    start: number,
    end: number,
    step: number,
  ): Promise<RangeResult & { stats: QueryStats }> {
    const started = performance.now();
    if (!(step > 0)) throw new QueryExecutionError('step must be positive');
    if (end < start) throw new QueryExecutionError('end must not be before start');
    const steps = Math.floor((end - start) / step) + 1;
    if (steps > this.maxPoints) {
      throw new QueryExecutionError(
        `exceeded maximum resolution of ${this.maxPoints} points per series; increase step or shorten the range`,
      );
    }
    const expr = typeof query === 'string' ? parseQuery(query) : query;
    if (expr.type === 'matrix')
      throw new QueryExecutionError('range query expression must not be a range vector');
    const stats: QueryStats = { seriesLoaded: 0, samplesLoaded: 0, steps, durationMs: 0 };
    const data = await this.prefetch(expr, start, end, stats);
    const ev = new Evaluation(data, this.lookbackMs);
    const out = new Map<string, { labels: Labels; points: Array<[number, number]> }>();
    for (let i = 0; i < steps; i++) {
      const t = start + i * step;
      const value = ev.eval(expr, t);
      const samples: VectorSample[] =
        value.type === 'scalar' ? [{ labels: {}, v: value.v }] : value.type === 'vector' ? value.samples : [];
      if (value.type === 'vector') assertUniqueLabels(samples);
      for (const s of samples) {
        const key = seriesKey({ [METRIC_NAME]: s.labels[METRIC_NAME] ?? '', ...s.labels });
        let series = out.get(key);
        if (!series) out.set(key, (series = { labels: s.labels, points: [] }));
        series.points.push([t, s.v]);
      }
    }
    stats.durationMs = performance.now() - started;
    const result = [...out.values()].sort((a, b) =>
      seriesKey(withName(a.labels)).localeCompare(seriesKey(withName(b.labels))),
    );
    return { resultType: 'matrix', result, stats };
  }
}

function withName(labels: Labels): Labels {
  return { [METRIC_NAME]: labels[METRIC_NAME] ?? '', ...labels };
}

function assertUniqueLabels(samples: VectorSample[]): void {
  if (samples.length < 2) return;
  const seen = new Set<string>();
  for (const s of samples) {
    const key = seriesKey(withName(s.labels));
    if (seen.has(key)) throw new QueryExecutionError('vector cannot contain metrics with the same labelset');
    seen.add(key);
  }
}
