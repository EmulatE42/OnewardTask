import { readFile } from 'node:fs/promises';
import pg from 'pg';

export type Db = pg.Pool;
export type Tx = pg.PoolClient;

export function createPool(databaseUrl: string, max: number): Db {
  const pool = new pg.Pool({ connectionString: databaseUrl, max });
  // An idle client erroring (e.g. DB restart) must not crash the process.
  pool.on('error', (err) => console.error('[db] idle client error', err.message));
  return pool;
}

export async function migrate(db: Db): Promise<void> {
  const sql = await readFile(new URL('./schema.sql', import.meta.url), 'utf8');
  // Serialize concurrent boots (several instances / test workers) applying DDL.
  const client = await db.connect();
  try {
    await client.query('SELECT pg_advisory_lock(424242)');
    await client.query(sql);
  } finally {
    await client.query('SELECT pg_advisory_unlock(424242)').catch(() => {});
    client.release();
  }
}

/**
 * Runs `fn` inside one transaction. Commits if it resolves, rolls back if it throws.
 * Keep the body short: no network calls inside (PLAN §2), except the deliberate
 * post_message case (§5.5), which manages its own transaction.
 */
export async function withTx<T>(db: Db, fn: (tx: Tx) => Promise<T>): Promise<T> {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}
