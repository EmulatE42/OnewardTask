import { readFile } from 'node:fs/promises';
import pg from 'pg';

export type Db = pg.Pool;
export type Tx = pg.PoolClient;

export interface PoolOptions {
  max: number;
  /** Fail fast instead of queueing forever when the pool is exhausted. */
  connectionTimeoutMillis?: number;
  /** Server-side statement timeout for every query on this pool. */
  statementTimeoutMs?: number;
}

export function createPool(databaseUrl: string, opts: PoolOptions): Db {
  const pool = new pg.Pool({
    connectionString: databaseUrl,
    max: opts.max,
    ...(opts.connectionTimeoutMillis !== undefined && { connectionTimeoutMillis: opts.connectionTimeoutMillis }),
    ...(opts.statementTimeoutMs !== undefined && { statement_timeout: opts.statementTimeoutMs }),
  });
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
 * Keep the body short: no network calls inside, except the deliberate
 * post_message case (handlers/outbox.ts), which manages its own transaction.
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

export function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
