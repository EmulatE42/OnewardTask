import { errorMessage } from '../db/index.js';
import type { WorkerDeps } from '../deps.js';
import { backoffMs, type PostPayload } from '../jobs.js';

interface PostJob {
  id: string;
  run_id: string | null;
  payload: PostPayload;
  attempts: number;
}

/**
 * PLAN §5.5 — send one pending chat post.
 *
 * The job row lock is deliberately held during the chat HTTP call: a concurrent cancel's
 * `DELETE … WHERE status='pending'` blocks until we commit. So each post of a run is either sent
 * before the cancel commits, or never (rule 4).
 *
 * Deadlock avoidance: cancel locks run → job. Here we hold the job lock, so the run is read with a
 * plain SELECT (no FOR SHARE / FOR UPDATE).
 *
 * At-least-once: a crash after the chat call but before COMMIT re-sends the post; message_id
 * lets the chat dedupe it.
 */
export async function dispatchNextPost(deps: WorkerDeps): Promise<boolean> {
  const { db, cfg, chat, hooks } = deps;
  const client = await db.connect();
  let job: PostJob | undefined;
  let failure: string | undefined;
  try {
    await client.query('BEGIN');
    const { rows } = await client.query<PostJob>(
      `SELECT id::text, run_id, payload, attempts FROM jobs
        WHERE kind = 'post_message' AND status = 'pending' AND run_after <= now()
        ORDER BY id
        FOR UPDATE SKIP LOCKED
        LIMIT 1`,
    );
    job = rows[0];
    if (!job) {
      await client.query('COMMIT');
      return false;
    }

    if (job.run_id) {
      // Plain reads (no row locks on runs/inbox) — see the lock-order note above.
      const r = await client.query<{ status: string; cancel_waiting: boolean }>(
        `SELECT r.status,
                EXISTS (SELECT 1 FROM inbox_events c
                         WHERE c.type = 'cancel' AND c.target_id = r.request_event_id
                           AND c.thread_id = r.thread_id AND c.processed_at IS NULL) AS cancel_waiting
           FROM runs r WHERE r.id = $1`,
        [job.run_id],
      );
      const run = r.rows[0];
      if (run?.status === 'cancelled' || run?.status === 'cancelling') {
        await client.query(`UPDATE jobs SET status = 'done', last_error = 'run cancelled' WHERE id = $1`, [job.id]);
        await client.query('COMMIT');
        return true;
      }
      if (run?.cancel_waiting) {
        // A cancel for this run is acked but not applied yet. Hold the post: once the cancel is
        // applied it deletes this post, or (cancel too late, e.g. already approved) it goes out then.
        // This makes rule 4 hold from the moment the cancel is acked, not only once it is processed.
        await client.query(`UPDATE jobs SET run_after = now() + $2::int * interval '1 millisecond' WHERE id = $1`, [
          job.id,
          Math.max(cfg.pollMs, 50),
        ]);
        await client.query('COMMIT');
        return false; // nothing sent — let the loop idle briefly
      }
    }

    await hooks?.beforeChatPost?.(job.id);
    try {
      await chat.post(job.payload.thread_id, {
        message_id: `post-${job.id}`,
        kind: job.payload.kind,
        text: job.payload.text,
        reply_to: job.payload.reply_to,
        run_id: job.run_id,
        ...(job.payload.proposal && { proposal: job.payload.proposal }),
      });
    } catch (err) {
      failure = errorMessage(err);
    }

    if (failure === undefined) {
      await client.query(`UPDATE jobs SET status = 'done', attempts = attempts + 1 WHERE id = $1`, [job.id]);
      await client.query('COMMIT');
      return true;
    }
    await client.query('ROLLBACK');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }

  // Chat call failed (lock already released): schedule a retry, or give up after max attempts.
  const attempts = job.attempts + 1;
  await db.query(
    `UPDATE jobs SET attempts = $2, last_error = $3,
            run_after = now() + $4::int * interval '1 millisecond',
            status = CASE WHEN $2 >= $5 THEN 'dead' ELSE 'pending' END
      WHERE id = $1 AND status = 'pending'`,
    [job.id, attempts, failure, backoffMs(attempts), cfg.maxPostAttempts],
  );
  console.error(`[outbox] post ${job.id} failed (attempt ${attempts}): ${failure}`);
  return true;
}
