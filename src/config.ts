import { z } from 'zod';
import { parseDuration } from './query/duration.js';

const duration = (fallback: string) =>
  z
    .string()
    .default(fallback)
    .transform((s, ctx) => {
      if (s === '0' || s === '0s') return 0;
      try {
        return parseDuration(s);
      } catch {
        ctx.addIssue({ code: 'custom', message: `invalid duration "${s}"` });
        return z.NEVER;
      }
    });

const bool = (fallback: boolean) =>
  z
    .enum(['true', 'false', '1', '0'])
    .default(fallback ? 'true' : 'false')
    .transform((v) => v === 'true' || v === '1');

const schema = z.object({
  PORT: z.coerce.number().int().min(0).max(65535).default(9464),
  HOST: z.string().default('0.0.0.0'),
  STORE: z.enum(['postgres', 'memory']).default('postgres'),
  DATABASE_URL: z.string().default('postgres://postgres:postgres@localhost:5432/tidemark'),
  DATA_DIR: z.string().default('./data'),
  WAL_FSYNC: z.enum(['always', 'never']).default('always'),
  FLUSH_INTERVAL: duration('2m'),
  CHUNK_MAX_SAMPLES: z.coerce.number().int().min(2).max(65535).default(120),
  RETENTION: duration('15d'),
  RULES_FILE: z.string().default('./rules/default.json'),
  EVAL_INTERVAL: duration('15s'),
  ALERT_WEBHOOK_URL: z.string().url().optional(),
  SELF_SCRAPE_INTERVAL: duration('15s'),
  EMBEDDED_COMPACTOR: bool(true),
  COMPACTION_INTERVAL: duration('5m'),
  COMPACTION_SETTLE: duration('10m'),
  LOOKBACK_DELTA: duration('5m'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
});

export type Config = z.infer<typeof schema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const parsed = schema.safeParse(env);
  if (!parsed.success) {
    const msg = parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; ');
    throw new Error(`invalid configuration: ${msg}`);
  }
  return parsed.data;
}
