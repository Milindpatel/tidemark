import fs from 'node:fs';
import { z } from 'zod';
import { ValidationError } from '../errors.js';
import { LABEL_NAME_RE } from '../labels.js';
import type { Expr } from '../query/ast.js';
import { parseDuration } from '../query/duration.js';
import { parseQuery } from '../query/parser.js';

const durationString = z.string().refine((s) => s === '0s' || s === '0' || safeDuration(s) !== null, {
  message: 'must be a duration like 30s, 5m or 1h',
});

function safeDuration(s: string): number | null {
  try {
    return parseDuration(s);
  } catch {
    return null;
  }
}

const labelMap = z
  .record(z.string(), z.string())
  .refine((m) => Object.keys(m).every((k) => LABEL_NAME_RE.test(k)), { message: 'invalid label name' });

const ruleSchema = z.object({
  alert: z.string().regex(/^[a-zA-Z_][a-zA-Z0-9_]*$/, 'alert name must be a valid identifier'),
  expr: z.string().min(1),
  for: durationString.default('0s'),
  keep_firing_for: durationString.default('0s'),
  labels: labelMap.default({}),
  annotations: z.record(z.string(), z.string()).default({}),
});

const fileSchema = z.object({
  groups: z
    .array(
      z.object({
        name: z.string().min(1),
        interval: durationString.optional(),
        rules: z.array(ruleSchema).min(1),
      }),
    )
    .default([]),
});

export interface AlertRule {
  group: string;
  name: string;
  expr: string;
  ast: Expr;
  forMs: number;
  keepFiringForMs: number;
  labels: Record<string, string>;
  annotations: Record<string, string>;
}

export interface RuleGroup {
  name: string;
  intervalMs: number | null;
  rules: AlertRule[];
}

function toMs(s: string): number {
  return s === '0s' || s === '0' ? 0 : parseDuration(s);
}

/** Validates a rules document: schema, unique names, and that every expression parses to an instant vector. */
export function parseRules(doc: unknown): RuleGroup[] {
  const parsed = fileSchema.safeParse(doc);
  if (!parsed.success) {
    const issue = parsed.error.issues[0]!;
    throw new ValidationError(`invalid rules file at ${issue.path.join('.') || '<root>'}: ${issue.message}`);
  }
  const seen = new Set<string>();
  return parsed.data.groups.map((g) => {
    if (seen.has(g.name)) throw new ValidationError(`duplicate rule group "${g.name}"`);
    seen.add(g.name);
    return {
      name: g.name,
      intervalMs: g.interval ? toMs(g.interval) : null,
      rules: g.rules.map((r) => {
        let ast: Expr;
        try {
          ast = parseQuery(r.expr);
        } catch (err) {
          throw new ValidationError(`rule ${g.name}/${r.alert}: ${(err as Error).message}`);
        }
        if (ast.type !== 'vector') {
          throw new ValidationError(`rule ${g.name}/${r.alert}: expression must return an instant vector`);
        }
        return {
          group: g.name,
          name: r.alert,
          expr: r.expr,
          ast,
          forMs: toMs(r.for),
          keepFiringForMs: toMs(r.keep_firing_for),
          labels: r.labels,
          annotations: r.annotations,
        };
      }),
    };
  });
}

export function loadRulesFile(path: string): RuleGroup[] {
  let doc: unknown;
  try {
    doc = JSON.parse(fs.readFileSync(path, 'utf8'));
  } catch (err) {
    throw new ValidationError(`cannot read rules file ${path}: ${(err as Error).message}`);
  }
  return parseRules(doc);
}

/** Expands `{{ $labels.name }}`, `{{ $value }}` and `{{ $value | printf "%.2f" }}` in annotations. */
export function renderTemplate(template: string, labels: Record<string, string>, value: number): string {
  return template.replace(/\{\{\s*([^}]+?)\s*\}\}/g, (whole, inner: string) => {
    const [head, ...pipes] = inner.split('|').map((p) => p.trim());
    let out: string;
    if (head === '$value') out = String(value);
    else if (head?.startsWith('$labels.')) out = labels[head.slice('$labels.'.length)] ?? '';
    else return whole;
    for (const pipe of pipes) {
      const m = /^printf\s+"%\.(\d+)f"$/.exec(pipe);
      if (m && head === '$value') out = value.toFixed(Number(m[1]));
      else if (pipe === 'humanizePercentage' && head === '$value') out = `${(value * 100).toFixed(1)}%`;
    }
    return out;
  });
}
