import { ValidationError } from '../errors.js';
import type { Sample } from '../tsdb/tsdb.js';

/**
 * Parser for the Prometheus text exposition format (the format scrapers and
 * most client libraries emit):
 *
 *   # HELP http_requests_total Total requests
 *   # TYPE http_requests_total counter
 *   http_requests_total{method="GET",code="200"} 1027 1735084800000
 *
 * Timestamps are optional milliseconds; samples without one get `defaultT`.
 */
export function parseExposition(text: string, defaultT: number, maxSamples = 100_000): Sample[] {
  const out: Sample[] = [];
  const lines = text.split('\n');
  for (let ln = 0; ln < lines.length; ln++) {
    const line = lines[ln]!.trim();
    if (line === '' || line.startsWith('#')) continue;
    try {
      out.push(parseLine(line, defaultT));
    } catch (err) {
      throw new ValidationError(`line ${ln + 1}: ${(err as Error).message}`);
    }
    if (out.length > maxSamples) throw new ValidationError(`request exceeds ${maxSamples} samples`);
  }
  return out;
}

function parseValue(token: string): number {
  switch (token) {
    case 'NaN':
      return NaN;
    case '+Inf':
    case 'Inf':
      return Infinity;
    case '-Inf':
      return -Infinity;
  }
  if (!/^[-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?$/.test(token)) throw new Error(`invalid value "${token}"`);
  return Number(token);
}

function parseLine(line: string, defaultT: number): Sample {
  const nameMatch = /^[a-zA-Z_:][a-zA-Z0-9_:]*/.exec(line);
  if (!nameMatch) throw new Error('expected metric name');
  const labels: Record<string, string> = { __name__: nameMatch[0] };
  let i = nameMatch[0].length;
  if (line[i] === '{') {
    i++;
    while (true) {
      while (line[i] === ' ') i++;
      if (line[i] === '}') {
        i++;
        break;
      }
      const lm = /^[a-zA-Z_][a-zA-Z0-9_]*/.exec(line.slice(i));
      if (!lm) throw new Error(`expected label name at column ${i + 1}`);
      const name = lm[0];
      i += name.length;
      while (line[i] === ' ') i++;
      if (line[i] !== '=') throw new Error(`expected "=" after label "${name}"`);
      i++;
      while (line[i] === ' ') i++;
      if (line[i] !== '"') throw new Error(`expected quoted value for label "${name}"`);
      i++;
      let value = '';
      while (true) {
        const ch = line[i];
        if (ch === undefined) throw new Error(`unterminated value for label "${name}"`);
        if (ch === '"') {
          i++;
          break;
        }
        if (ch === '\\') {
          const next = line[i + 1];
          if (next === 'n') value += '\n';
          else if (next === '\\' || next === '"') value += next;
          else throw new Error(`invalid escape "\\${next ?? ''}" in label "${name}"`);
          i += 2;
          continue;
        }
        value += ch;
        i++;
      }
      if (name in labels) throw new Error(`duplicate label "${name}"`);
      labels[name] = value;
      while (line[i] === ' ') i++;
      if (line[i] === ',') i++;
      else if (line[i] !== '}') throw new Error(`expected "," or "}" at column ${i + 1}`);
    }
  }
  const rest = line.slice(i).trim().split(/\s+/);
  if (rest.length < 1 || rest[0] === '') throw new Error('missing value');
  if (rest.length > 2) throw new Error('unexpected trailing tokens');
  const v = parseValue(rest[0]!);
  let t = defaultT;
  if (rest.length === 2) {
    if (!/^-?\d+$/.test(rest[1]!)) throw new Error(`invalid timestamp "${rest[1]}"`);
    t = Number(rest[1]);
  }
  return { labels, t, v };
}

/** Renders samples back into exposition text (used by the load generator). */
export function formatExposition(
  samples: ReadonlyArray<{ labels: Record<string, string>; t?: number; v: number }>,
) {
  return (
    samples
      .map(({ labels, t, v }) => {
        const { __name__: name, ...rest } = labels;
        const pairs = Object.entries(rest).map(
          ([k, val]) => `${k}="${val.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')}"`,
        );
        const value = Number.isNaN(v)
          ? 'NaN'
          : v === Infinity
            ? '+Inf'
            : v === -Infinity
              ? '-Inf'
              : String(v);
        return `${name}${pairs.length ? `{${pairs.join(',')}}` : ''} ${value}${t === undefined ? '' : ` ${t}`}`;
      })
      .join('\n') + '\n'
  );
}
