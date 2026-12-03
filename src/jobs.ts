import type { Db, Tx } from './db/index.js';

/**
 * Job queue helpers. The queue is the `jobs` table, so a state change and the
 * jobs it causes commit in one transaction (transactional outbox).
 *
 * Leasing applies to run_agent and write_record only. post_message is NEVER claimed here —
 * it stays 'pending' until sent and is handled by the outbox dispatcher (handlers/outbox.ts), because cancel
 * deletes `WHERE status='pending'` and must not miss a message that is about to be sent.
 */

export type LeasedKind = 'run_agent' | 'write_record';

export interface ClaimedJob {
  id: string;
  kind: LeasedKind;
  payload: Record<string, unknown>;
  run_id: string | null;
  /** Incremented on every claim; doubles as a fencing token for this lease. */
  attempts: number;
  /**
   * Local monotonic time (performance.now()) taken BEFORE the claim query was sent. The DB set
   * locked_until = (its now() at execution) + lease, which is later than this, so
   * claimedAt + leaseMs is a safe lower bound for when the lease can expire.
   */
  claimedAt: number;
}

export class LeaseLostError extends Error {
  constructor(jobId: string) {
    super(`lease lost for job ${jobId}`);
  }
}

export async function enqueueJob(
  tx: Tx,
  kind: LeasedKind,
  payload: Record<string, unknown>,
  runId: string | null,
): Promise<void> {
  await tx.query(`INSERT INTO jobs (kind, payload, run_id) VALUES ($1, $2, $3)`, [kind, JSON.stringify(payload), runId]);
}

export interface PostPayload {
  thread_id: string;
  /** event_id of the chat message this post answers (the request), like a threaded reply. */
  reply_to: string;
  kind: string;
  text: string;
  proposal?: { id: string; record_id: string; change: Record<string, unknown>; expected_version: number };
}

/**
 * Enqueue a chat post. `runId` binds it to a run: if that run gets cancelled before the post is
 * sent, the post is deleted / skipped (rule 4). `null` = not run-bound (e.g. "thread is busy").
 */
export async function enqueuePost(tx: Tx, runId: string | null, payload: PostPayload): Promise<void> {
  await tx.query(`INSERT INTO jobs (kind, payload, run_id) VALUES ('post_message', $1, $2)`, [
    JSON.stringify(payload),
    runId,
  ]);
}

/**
 * Claim one ready job of the given kinds. A job is ready if it is pending, or 'running' with an
 * expired lease (its worker crashed) — that reclaim IS the restart recovery.
 */
export async function claimJob(db: Db, kinds: LeasedKind[], leaseMs: number): Promise<ClaimedJob | undefined> {
  const claimedAt = performance.now();
  const { rows } = await db.query<Omit<ClaimedJob, 'claimedAt'>>(
    `UPDATE jobs
        SET status = 'running',
            locked_until = now() + $2::int * interval '1 millisecond',
            attempts = attempts + 1
      WHERE id = (
        SELECT id FROM jobs
         WHERE kind = ANY($1::text[])
           AND status IN ('pending', 'running')
           AND run_after <= now()
           AND (locked_until IS NULL OR locked_until < now())
         ORDER BY id
         FOR UPDATE SKIP LOCKED
         LIMIT 1)
      RETURNING id::text, kind, payload, run_id, attempts`,
    [kinds, leaseMs],
  );
  return rows[0] && { ...rows[0], claimedAt };
}

/** Extend the lease. Returns false if the lease was lost (someone reclaimed the job). */
export async function heartbeat(db: Db, job: ClaimedJob, leaseMs: number): Promise<boolean> {
  const res = await db.query(
    `UPDATE jobs SET locked_until = now() + $3::int * interval '1 millisecond'
      WHERE id = $1 AND attempts = $2 AND status = 'running'`,
    [job.id, job.attempts, leaseMs],
  );
  return res.rowCount === 1;
}

/**
 * Mark the job done inside the caller's transaction. Fenced by `attempts`: if another worker
 * reclaimed the job meanwhile, this throws and the caller's whole transaction rolls back, so a
 * "zombie" worker can never commit results after losing its lease.
 */
export async function completeJob(tx: Tx, job: ClaimedJob): Promise<void> {
  const res = await tx.query(
    `UPDATE jobs SET status = 'done', locked_until = NULL
      WHERE id = $1 AND attempts = $2 AND status = 'running'`,
    [job.id, job.attempts],
  );
  if (res.rowCount !== 1) throw new LeaseLostError(job.id);
}

/** Put the job back for a later retry (fenced). */
export async function retryJob(db: Db, job: ClaimedJob, delayMs: number, error: string): Promise<void> {
  await db.query(
    `UPDATE jobs SET status = 'pending', locked_until = NULL,
            run_after = now() + $3::int * interval '1 millisecond', last_error = $4
      WHERE id = $1 AND attempts = $2 AND status = 'running'`,
    [job.id, job.attempts, delayMs, error],
  );
}

export function backoffMs(attempt: number, baseMs = 200, maxMs = 10_000): number {
  const exp = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(exp / 2 + Math.random() * (exp / 2)); // jitter
}
