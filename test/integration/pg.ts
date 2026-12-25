import pg from 'pg';
import { PgChunkStore } from '../../src/tsdb/pg-store.js';

export const TEST_DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/tidemark_test';

/** Drops and recreates the public schema, then returns a migrated store on a fresh pool. */
export async function freshStore(): Promise<PgChunkStore> {
  const admin = new pg.Client({ connectionString: TEST_DATABASE_URL });
  await admin.connect();
  await admin.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public;');
  await admin.end();
  const store = PgChunkStore.fromUrl(TEST_DATABASE_URL);
  await store.init();
  return store;
}
