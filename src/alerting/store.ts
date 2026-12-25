import type pg from 'pg';

export type AlertState = 'pending' | 'firing' | 'resolved';

export interface Alert {
  rule: string;
  fingerprint: string;
  labels: Record<string, string>;
  annotations: Record<string, string>;
  state: AlertState;
  value: number;
  activeAt: number;
  firedAt: number | null;
  resolvedAt: number | null;
  lastEvalAt: number;
  /** Last time the expression returned this series (for keep_firing_for). */
  lastSeenAt: number;
}

/** Persists alert state so `for` timers and firing alerts survive restarts. */
export interface AlertStore {
  load(): Promise<Alert[]>;
  upsert(alerts: readonly Alert[]): Promise<void>;
  remove(keys: ReadonlyArray<{ rule: string; fingerprint: string }>): Promise<void>;
}

export class MemoryAlertStore implements AlertStore {
  readonly rows = new Map<string, Alert>();
  async load(): Promise<Alert[]> {
    return [...this.rows.values()].map((a) => ({ ...a }));
  }
  async upsert(alerts: readonly Alert[]): Promise<void> {
    for (const a of alerts) this.rows.set(`${a.rule}\u0000${a.fingerprint}`, { ...a });
  }
  async remove(keys: ReadonlyArray<{ rule: string; fingerprint: string }>): Promise<void> {
    for (const k of keys) this.rows.delete(`${k.rule}\u0000${k.fingerprint}`);
  }
}

export class PgAlertStore implements AlertStore {
  constructor(private readonly pool: pg.Pool) {}

  async load(): Promise<Alert[]> {
    const { rows } = await this.pool.query<{
      rule: string;
      fingerprint: string;
      labels: Record<string, string>;
      annotations: Record<string, string>;
      state: AlertState;
      value: number | null;
      active_at: number;
      fired_at: number | null;
      resolved_at: number | null;
      last_eval_at: number;
    }>('SELECT * FROM alert_state');
    return rows.map((r) => ({
      rule: r.rule,
      fingerprint: r.fingerprint,
      labels: r.labels,
      annotations: r.annotations,
      state: r.state,
      value: r.value ?? NaN,
      activeAt: r.active_at,
      firedAt: r.fired_at,
      resolvedAt: r.resolved_at,
      lastEvalAt: r.last_eval_at,
      lastSeenAt: r.last_eval_at,
    }));
  }

  async upsert(alerts: readonly Alert[]): Promise<void> {
    if (alerts.length === 0) return;
    const values: unknown[] = [];
    const tuples = alerts.map((a, i) => {
      values.push(
        a.rule,
        a.fingerprint,
        JSON.stringify(a.labels),
        JSON.stringify(a.annotations),
        a.state,
        Number.isFinite(a.value) ? a.value : null,
        a.activeAt,
        a.firedAt,
        a.resolvedAt,
        a.lastEvalAt,
      );
      const b = i * 10;
      return `(${Array.from({ length: 10 }, (_, j) => `$${b + j + 1}`).join(',')})`;
    });
    await this.pool.query(
      `INSERT INTO alert_state (rule, fingerprint, labels, annotations, state, value, active_at, fired_at, resolved_at, last_eval_at)
       VALUES ${tuples.join(',')}
       ON CONFLICT (rule, fingerprint) DO UPDATE SET
         labels = EXCLUDED.labels, annotations = EXCLUDED.annotations, state = EXCLUDED.state,
         value = EXCLUDED.value, active_at = EXCLUDED.active_at, fired_at = EXCLUDED.fired_at,
         resolved_at = EXCLUDED.resolved_at, last_eval_at = EXCLUDED.last_eval_at`,
      values,
    );
  }

  async remove(keys: ReadonlyArray<{ rule: string; fingerprint: string }>): Promise<void> {
    if (keys.length === 0) return;
    await this.pool.query(
      `DELETE FROM alert_state a USING unnest($1::text[], $2::text[]) AS k(rule, fingerprint)
        WHERE a.rule = k.rule AND a.fingerprint = k.fingerprint`,
      [keys.map((k) => k.rule), keys.map((k) => k.fingerprint)],
    );
  }
}
