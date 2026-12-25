import { createHash } from 'node:crypto';
import { ValidationError } from './errors.js';

/** A label set. `__name__` holds the metric name. Treated as immutable everywhere. */
export type Labels = Readonly<Record<string, string>>;

export const METRIC_NAME = '__name__';
export const METRIC_NAME_RE = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/;
export const LABEL_NAME_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

export const MAX_LABELS = 32;
export const MAX_LABEL_VALUE_LENGTH = 2048;

export function sortedNames(labels: Labels): string[] {
  return Object.keys(labels).sort();
}

/**
 * Validates and normalises a label set: drops empty values (an empty label is
 * equivalent to an absent one) and enforces naming rules and cardinality limits.
 */
export function normalizeLabels(input: Record<string, string>): Labels {
  const name = input[METRIC_NAME];
  if (name === undefined || name === '') throw new ValidationError('missing metric name');
  if (!METRIC_NAME_RE.test(name)) throw new ValidationError(`invalid metric name "${name}"`);
  const out: Record<string, string> = {};
  let count = 0;
  for (const key of Object.keys(input).sort()) {
    const value = input[key];
    if (typeof value !== 'string') throw new ValidationError(`label "${key}" must be a string`);
    if (value === '') continue;
    if (key !== METRIC_NAME && !LABEL_NAME_RE.test(key)) {
      throw new ValidationError(`invalid label name "${key}"`);
    }
    if (key.startsWith('__') && key !== METRIC_NAME) {
      throw new ValidationError(`label names starting with "__" are reserved ("${key}")`);
    }
    if (value.length > MAX_LABEL_VALUE_LENGTH) {
      throw new ValidationError(`value of label "${key}" exceeds ${MAX_LABEL_VALUE_LENGTH} characters`);
    }
    out[key] = value;
    count++;
  }
  if (count > MAX_LABELS) throw new ValidationError(`too many labels (${count} > ${MAX_LABELS})`);
  return Object.freeze(out);
}

function escapeValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
}

/** Canonical, order-independent text form: `name{a="1",b="2"}`. Used as the series identity key. */
export function seriesKey(labels: Labels): string {
  const name = labels[METRIC_NAME] ?? '';
  const parts: string[] = [];
  for (const key of sortedNames(labels)) {
    if (key === METRIC_NAME) continue;
    parts.push(`${key}="${escapeValue(labels[key] as string)}"`);
  }
  return `${name}{${parts.join(',')}}`;
}

/** Short stable hash of a label set (used for alert fingerprints). */
export function fingerprint(labels: Labels): string {
  return createHash('sha256').update(seriesKey(labels)).digest('hex').slice(0, 16);
}

export function dropName(labels: Labels): Labels {
  if (!(METRIC_NAME in labels)) return labels;
  const { [METRIC_NAME]: _drop, ...rest } = labels;
  return rest;
}

export function keepOnly(labels: Labels, names: readonly string[]): Labels {
  const out: Record<string, string> = {};
  for (const name of names) {
    const value = labels[name];
    if (value !== undefined) out[name] = value;
  }
  return out;
}

export function without(labels: Labels, names: readonly string[]): Labels {
  const out: Record<string, string> = { ...labels };
  for (const name of names) delete out[name];
  return out;
}

/** Signature of a label set used for grouping/matching; includes only the given label names (or all but excluded). */
export function signature(labels: Labels, names: readonly string[], include: boolean): string {
  const picked = include ? keepOnly(labels, names) : without(labels, [...names, METRIC_NAME]);
  const keys = Object.keys(picked).sort();
  return keys.map((k) => `${k}\u0000${picked[k]}`).join('\u0001');
}
