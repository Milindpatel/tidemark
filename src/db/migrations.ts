import type pg from 'pg';

/** Ordered, append-only schema migrations. Never edit an applied migration; add a new one. */
export const MIGRATIONS: ReadonlyArray<{ version: number; name: string; sql: string }> = [
  {
    version: 1,
    name: 'series_and_chunks',
    sql: `
      CREATE TABLE series (
        id          bigserial PRIMARY KEY,
        key         text NOT NULL UNIQUE,
        labels      jsonb NOT NULL,
        created_at  timestamptz NOT NULL DEFAULT now()
      );
      CREATE INDEX series_labels_gin ON series USING gin (labels jsonb_path_ops);

      CREATE TABLE chunks (
        id           bigserial PRIMARY KEY,
        series_id    bigint NOT NULL REFERENCES series(id) ON DELETE CASCADE,
        min_t        bigint NOT NULL,
        max_t        bigint NOT NULL,
        num_samples  integer NOT NULL CHECK (num_samples > 0),
        level        smallint NOT NULL DEFAULT 0,
        data         bytea NOT NULL,
        created_at   timestamptz NOT NULL DEFAULT now(),
        CHECK (max_t >= min_t)
      );
      CREATE INDEX chunks_series_time ON chunks (series_id, max_t, min_t);
      CREATE INDEX chunks_level_max_t ON chunks (level, max_t);
    `,
  },
  {
    version: 2,
    name: 'alert_state',
    sql: `
      CREATE TABLE alert_state (
        rule          text NOT NULL,
        fingerprint   text NOT NULL,
        labels        jsonb NOT NULL,
        annotations   jsonb NOT NULL DEFAULT '{}'::jsonb,
        state         text NOT NULL CHECK (state IN ('pending', 'firing', 'resolved')),
        value         double precision,
        active_at     bigint NOT NULL,
        fired_at      bigint,
        resolved_at   bigint,
        last_eval_at  bigint NOT NULL,
        PRIMARY KEY (rule, fingerprint)
      );
    `,
  },
  {
    version: 3,
    name: 'maintenance_runs',
    sql: `
      CREATE TABLE maintenance_runs (
        id           bigserial PRIMARY KEY,
        worker       text NOT NULL,
        kind         text NOT NULL,
        series       integer NOT NULL DEFAULT 0,
        chunks_in    integer NOT NULL DEFAULT 0,
        chunks_out   integer NOT NULL DEFAULT 0,
        deleted      integer NOT NULL DEFAULT 0,
        started_at   timestamptz NOT NULL,
        finished_at  timestamptz NOT NULL DEFAULT now()
      );
    `,
  },
];

const LOCK_KEY = 728_431_001; // arbitrary, app-specific advisory lock id

/** Applies pending migrations under a session advisory lock so concurrent replicas don't race. */
export async function migrate(pool: pg.Pool): Promise<number[]> {
  const client = await pool.connect();
  const applied: number[] = [];
  try {
    await client.query('SELECT pg_advisory_lock($1)', [LOCK_KEY]);
    await client.query(`CREATE TABLE IF NOT EXISTS schema_migrations (
      version integer PRIMARY KEY, name text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`);
    const { rows } = await client.query<{ version: number }>('SELECT version FROM schema_migrations');
    const done = new Set(rows.map((r) => r.version));
    for (const m of MIGRATIONS) {
      if (done.has(m.version)) continue;
      await client.query('BEGIN');
      try {
        await client.query(m.sql);
        await client.query('INSERT INTO schema_migrations (version, name) VALUES ($1, $2)', [
          m.version,
          m.name,
        ]);
        await client.query('COMMIT');
        applied.push(m.version);
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [LOCK_KEY]).catch(() => undefined);
    client.release();
  }
  return applied;
}
