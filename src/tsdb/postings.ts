import type { Labels } from '../labels.js';
import { ValidationError } from '../errors.js';

export type MatchOp = '=' | '!=' | '=~' | '!~';

export interface Matcher {
  readonly name: string;
  readonly op: MatchOp;
  readonly value: string;
}

const regexCache = new Map<string, RegExp>();

function compile(pattern: string): RegExp {
  let re = regexCache.get(pattern);
  if (!re) {
    try {
      // PromQL regexes are fully anchored.
      re = new RegExp(`^(?:${pattern})$`, 's');
    } catch (err) {
      throw new ValidationError(`invalid regex "${pattern}": ${(err as Error).message}`);
    }
    if (regexCache.size > 1000) regexCache.clear();
    regexCache.set(pattern, re);
  }
  return re;
}

export function matcher(name: string, op: MatchOp, value: string): Matcher {
  if (op === '=~' || op === '!~') compile(value); // validate eagerly
  return { name, op, value };
}

/** Absent labels behave as the empty string, as in Prometheus. */
export function matches(m: Matcher, labels: Labels): boolean {
  const v = labels[m.name] ?? '';
  switch (m.op) {
    case '=':
      return v === m.value;
    case '!=':
      return v !== m.value;
    case '=~':
      return compile(m.value).test(v);
    case '!~':
      return !compile(m.value).test(v);
  }
}

export function matchesEmpty(m: Matcher): boolean {
  return matches(m, {});
}

/**
 * Inverted index: label name -> label value -> series ids. Equality matchers on
 * non-empty values become set intersections; everything else is a filter over
 * the narrowed candidate set.
 */
export class PostingsIndex {
  private readonly postings = new Map<string, Map<string, Set<number>>>();
  private readonly all = new Map<number, Labels>();

  add(id: number, labels: Labels): void {
    if (this.all.has(id)) return;
    this.all.set(id, labels);
    for (const [name, value] of Object.entries(labels)) {
      let values = this.postings.get(name);
      if (!values) this.postings.set(name, (values = new Map()));
      let ids = values.get(value);
      if (!ids) values.set(value, (ids = new Set()));
      ids.add(id);
    }
  }

  get size(): number {
    return this.all.size;
  }

  labels(id: number): Labels | undefined {
    return this.all.get(id);
  }

  select(matchers: readonly Matcher[]): number[] {
    let candidates: Set<number> | null = null;
    const equality = matchers.filter((m) => m.op === '=' && m.value !== '');
    // Intersect smallest-first to keep intermediate sets tiny.
    const sets = equality
      .map((m) => this.postings.get(m.name)?.get(m.value) ?? new Set<number>())
      .sort((a, b) => a.size - b.size);
    for (const set of sets) {
      if (candidates === null) candidates = new Set(set);
      else for (const id of candidates) if (!set.has(id)) candidates.delete(id);
      if (candidates.size === 0) return [];
    }
    const pool: Iterable<number> = candidates ?? this.all.keys();
    const out: number[] = [];
    for (const id of pool) {
      const labels = this.all.get(id)!;
      if (matchers.every((m) => matches(m, labels))) out.push(id);
    }
    return out.sort((a, b) => a - b);
  }

  labelNames(): string[] {
    return [...this.postings.keys()].sort();
  }

  labelValues(name: string): string[] {
    return [...(this.postings.get(name)?.keys() ?? [])].sort();
  }

  /** Top label names by number of distinct values; used for cardinality stats. */
  cardinality(limit = 10): Array<{ name: string; values: number }> {
    return [...this.postings]
      .map(([name, values]) => ({ name, values: values.size }))
      .sort((a, b) => b.values - a.values || a.name.localeCompare(b.name))
      .slice(0, limit);
  }
}
