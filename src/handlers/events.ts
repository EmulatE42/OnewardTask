import { randomUUID } from 'node:crypto';
import { errorMessage, type Tx } from '../db/index.js';
import type { WorkerDeps } from '../deps.js';
import type { ApproveEvent, ChatEvent, MessageEvent, RejectEvent } from '../events.js';
import { backoffMs, enqueueJob, enqueuePost } from '../jobs.js';

interface InboxRow {
  event_id: string;
  type: ChatEvent['type'];
  thread_id: string;
  target_id: string | null;
  payload: ChatEvent;
  attempts: number;
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * PLAN §5.2 — process one inbox event in ONE transaction:
 * claim the row → take the per-thread advisory lock → apply the state change + enqueue jobs →
 * mark processed → commit. A crash anywhere before COMMIT leaves the event unprocessed and it is
 * simply processed again after restart (rule 6).
 *
 * Returns true if an event was claimed (processed or failed), false if the inbox was empty.
 */
export async function processNextEvent(deps: WorkerDeps): Promise<boolean> {
  const { db, cfg, hooks } = deps;
  const client = await db.connect();
  let claimed: InboxRow | undefined;
  try {
    await client.query('BEGIN');
    const { rows } = await client.query<InboxRow>(
      `SELECT event_id, type, thread_id, target_id, payload, attempts
         FROM inbox_events
        WHERE processed_at IS NULL AND dead_at IS NULL
          AND (retry_after IS NULL OR retry_after <= now())
        ORDER BY received_at, event_id
        FOR UPDATE SKIP LOCKED
        LIMIT 1`,
    );
    claimed = rows[0];
    if (!claimed) {
      await client.query('COMMIT');
      return false;
    }

    // Serialize all events of this thread (PLAN §5.2). Without this, a concurrent message and
    // cancel can both miss each other's uncommitted writes and the cancel is lost. The two-key
    // form keeps this key space separate from the migration lock. Released at COMMIT/ROLLBACK,
    // including when the process dies.
    await client.query('SELECT pg_advisory_xact_lock(1, hashtext($1))', [claimed.thread_id]);

    // Everything the event does happens inside a savepoint. If it fails, only the savepoint is
    // rolled back: the transaction — and with it the row lock on this event — stays alive while
    // the failure is recorded. (Recording it after a full ROLLBACK let another loop claim the
    // event in between and both wrote the same attempts value: a lost increment.)
    await client.query('SAVEPOINT apply_event');
    let failure: unknown;
    try {
      await hooks?.beforeApplyEvent?.(claimed.event_id);
      await applyEvent(client, claimed, deps);
      await client.query('UPDATE inbox_events SET processed_at = now() WHERE event_id = $1', [claimed.event_id]);
    } catch (err) {
      failure = err;
      await client.query('ROLLBACK TO SAVEPOINT apply_event');
    }
    if (failure !== undefined) await recordFailure(client, claimed, failure, cfg.maxEventAttempts);
    await client.query('COMMIT');
    return true;
  } catch (err) {
    // The connection/transaction itself failed: nothing was applied or recorded. The event stays
    // unprocessed and is picked up again.
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Failure handling for an event, inside its (still locked) transaction:
 * - retry with backoff, so a short transient problem (deadlock, lock timeout) cannot burn all
 *   attempts within milliseconds;
 * - after MAX_EVENT_ATTEMPTS the event is dead (poison protection) — EXCEPT cancel events:
 *   dropping a cancel would let a cancelled run post and be approved (rule 4). A cancel keeps
 *   retrying (backoff capped) and is logged as an alert. Meanwhile the acked cancel already
 *   blocks approval and run-bound posts (see handleApprove and the outbox dispatcher).
 */
async function recordFailure(tx: Tx, row: InboxRow, err: unknown, maxAttempts: number): Promise<void> {
  const attempts = row.attempts + 1;
  const canDie = row.type !== 'cancel';
  const dead = canDie && attempts >= maxAttempts;
  await tx.query(
    `UPDATE inbox_events
        SET attempts = $2,
            last_error = $3,
            retry_after = now() + $4::int * interval '1 millisecond',
            dead_at = CASE WHEN $5 THEN now() END
      WHERE event_id = $1`,
    [row.event_id, attempts, errorMessage(err), backoffMs(attempts, 50, 2_000), dead],
  );
  const level = !canDie && attempts >= maxAttempts ? '[ALERT] ' : '';
  console.error(
    `${level}[inbox] ${row.type} ${row.event_id} failed (attempt ${attempts})` +
      `${dead ? ' — marked dead' : ''}: ${errorMessage(err)}`,
  );
}

async function applyEvent(tx: Tx, row: InboxRow, deps: WorkerDeps): Promise<void> {
  const e = row.payload;
  switch (e.type) {
    case 'message':
      return handleMessage(tx, e, deps);
    case 'cancel':
      return handleCancel(tx, e.thread_id, e.target_id);
    case 'approve':
      return handleApprove(tx, e);
    case 'reject':
      return handleReject(tx, e);
  }
}

// ------------------------------------------------------------------ message

async function handleMessage(tx: Tx, e: MessageEvent, deps: WorkerDeps): Promise<void> {
  // Early cancel (PLAN §3): the cancel was processed before this message. The cancel row is
  // in inbox_events from the moment it was acked, processed or not.
  const early = await tx.query(
    `SELECT 1 FROM inbox_events WHERE type = 'cancel' AND target_id = $1 AND thread_id = $2 LIMIT 1`,
    [e.event_id, e.thread_id],
  );
  await deps.hooks?.afterCancelCheck?.(e.event_id);

  const runId = randomUUID();
  if (early.rowCount) {
    // Record the run as cancelled so the request is accounted for. No agent run, nothing from the
    // run. The cancel found no run when it was processed and posted nothing, so the confirmation is
    // posted here — thread-level (not run-bound), like every cancel confirmation — so that every
    // request gets an answer.
    await tx.query(
      `INSERT INTO runs (id, thread_id, request_event_id, request_text, status)
       VALUES ($1, $2, $3, $4, 'cancelled')`,
      [runId, e.thread_id, e.event_id, e.text],
    );
    await enqueuePost(tx, null, { thread_id: e.thread_id, reply_to: e.event_id, kind: 'cancelled', text: 'Request cancelled.' });
    return;
  }

  // Rule 3: the partial unique index one_active_run allows at most one active run per thread
  // ('running', or 'cancelling' while a cancelled run's stream is still shutting down).
  const inserted = await tx.query(
    `INSERT INTO runs (id, thread_id, request_event_id, request_text, status)
     VALUES ($1, $2, $3, $4, 'running')
     ON CONFLICT (thread_id) WHERE status IN ('running', 'cancelling') DO NOTHING
     RETURNING id`,
    [runId, e.thread_id, e.event_id, e.text],
  );

  if (inserted.rowCount === 1) {
    await enqueueJob(tx, 'run_agent', { run_id: runId }, runId);
    await enqueuePost(tx, runId, { thread_id: e.thread_id, reply_to: e.event_id, kind: 'working', text: 'Working on it…' });
  } else {
    // Busy thread: not run-bound, so a cancel of the running request does not suppress it.
    await enqueuePost(tx, null, {
      thread_id: e.thread_id,
      reply_to: e.event_id,
      kind: 'busy',
      text: 'A request is already in progress in this thread. Please wait for it to finish or cancel it.',
    });
  }
}

// ------------------------------------------------------------------ cancel

interface RunRow {
  id: string;
  status: 'running' | 'cancelling' | 'proposed' | 'cancelled' | 'failed';
}

async function handleCancel(tx: Tx, threadId: string, requestEventId: string): Promise<void> {
  // Lock order everywhere: run row → (proposal row) → job rows. See PLAN §2 / §5.5.
  const { rows } = await tx.query<RunRow>(
    `SELECT id, status FROM runs WHERE request_event_id = $1 AND thread_id = $2 FOR UPDATE`,
    [requestEventId, threadId],
  );
  const run = rows[0];
  if (!run) return; // message not processed yet — it will see this cancel (handleMessage)

  if (run.status === 'running') {
    await cancelRunningRun(tx, run.id);
    await enqueuePost(tx, null, { thread_id: threadId, reply_to: requestEventId, kind: 'cancelled', text: 'Request cancelled.' });
    return;
  }

  if (run.status === 'proposed') {
    const p = await tx.query<{ id: string; status: string }>(
      `SELECT id, status FROM proposals WHERE run_id = $1 FOR UPDATE`,
      [run.id],
    );
    const proposal = p.rows[0];
    if (proposal?.status === 'pending') {
      await tx.query(`UPDATE proposals SET status = 'cancelled' WHERE id = $1`, [proposal.id]);
      await setRunCancelled(tx, run.id, 'cancelled'); // the agent stream is already over
      await enqueuePost(tx, null, {
        thread_id: threadId,
        reply_to: requestEventId,
        kind: 'cancelled',
        text: 'Request cancelled. The proposal can no longer be approved.',
      });
    } else if (proposal?.status === 'approved') {
      // Decision (PLAN §9): cancel after approval is too late — the write may already be in flight.
      await enqueuePost(tx, null, {
        thread_id: threadId,
        reply_to: requestEventId,
        kind: 'cancel_too_late',
        text: 'Too late to cancel: the proposal was already approved.',
      });
    }
    // rejected → nothing to cancel
  }
  // cancelling / cancelled / failed → no-op (duplicate cancel or run already over)
}

/**
 * Cancel a run whose agent may be streaming right now.
 *
 * Rule 3 subtlety: the run must keep the thread busy until the agent stream has really stopped.
 * The stream notices the cancel only at its next status poll (≤ CANCEL_POLL_MS), so marking the run
 * 'cancelled' here would free the thread while the old stream is still running, and a new request
 * could start a second stream in parallel (found by the crash test under load). So:
 *  - agent job not claimed yet → drop it, run 'cancelled' (no stream exists);
 *  - agent job claimed (streaming, or its worker crashed) → run 'cancelling'. It still occupies the
 *    thread (one_active_run covers it) but behaves as cancelled for posts and approvals. The agent
 *    job moves it to 'cancelled' once the stream has ended (or the lease-expiry recovery does).
 */
async function cancelRunningRun(tx: Tx, runId: string): Promise<void> {
  // Lock order run (already locked by the caller) → job.
  const job = await tx.query<{ id: string; status: string }>(
    `SELECT id, status FROM jobs WHERE run_id = $1 AND kind = 'run_agent' FOR UPDATE`,
    [runId],
  );
  const agentJob = job.rows[0];
  if (agentJob?.status === 'pending') {
    await tx.query(`UPDATE jobs SET status = 'done', last_error = 'run cancelled' WHERE id = $1`, [agentJob.id]);
  }
  await setRunCancelled(tx, runId, agentJob?.status === 'running' ? 'cancelling' : 'cancelled');
}

/** Set the run's cancel state and drop its unsent posts, in the caller's transaction (rule 4). */
async function setRunCancelled(tx: Tx, runId: string, status: 'cancelling' | 'cancelled'): Promise<void> {
  await tx.query(`UPDATE runs SET status = $2, updated_at = now() WHERE id = $1`, [runId, status]);
  // If the outbox dispatcher is sending one of these right now, it holds the row lock and this
  // DELETE waits for it: that message was sent before the cancel committed. After it commits
  // (status='done') the row no longer matches and is not deleted. Everything else is deleted, and
  // the dispatcher additionally skips posts of cancelling/cancelled runs.
  await tx.query(`DELETE FROM jobs WHERE run_id = $1 AND kind = 'post_message' AND status = 'pending'`, [runId]);
}

// ------------------------------------------------------------------ approve / reject

interface ProposalRow {
  id: string;
  run_id: string;
  request_event_id: string;
  status: 'pending' | 'approved' | 'rejected' | 'cancelled';
}

async function lockProposal(tx: Tx, e: ApproveEvent | RejectEvent): Promise<ProposalRow | undefined> {
  if (!UUID_RE.test(e.target_id)) {
    console.warn(`[inbox] ${e.type} ${e.event_id}: target_id is not a proposal id`);
    return undefined;
  }
  // thread_id in the WHERE clause: an approve from another thread carrying this id is ignored,
  // and we never lock another thread's rows while holding this thread's advisory lock.
  // FOR UPDATE OF p: lock only the proposal row, never the run row (lock order run → proposal).
  const { rows } = await tx.query<ProposalRow>(
    `SELECT p.id, p.run_id, r.request_event_id, p.status
       FROM proposals p JOIN runs r ON r.id = p.run_id
      WHERE p.id = $1 AND p.thread_id = $2
      FOR UPDATE OF p`,
    [e.target_id, e.thread_id],
  );
  if (!rows[0]) console.warn(`[inbox] ${e.type} ${e.event_id}: no proposal ${e.target_id} in thread ${e.thread_id}`);
  return rows[0];
}

async function handleApprove(tx: Tx, e: ApproveEvent): Promise<void> {
  const proposal = await lockProposal(tx, e);
  // Not pending = duplicate approve, already rejected, or cancelled (rule 4) → nothing happens.
  if (!proposal || proposal.status !== 'pending') return;

  // An acked cancel always wins over an approve that has not been applied yet — even if the
  // cancel is still waiting in the inbox (e.g. retrying after a failure, or simply not picked up
  // yet). Otherwise "cancel, then approve" could write if the approve is processed first (rule 4).
  if (await hasAckedCancel(tx, e.thread_id, proposal.request_event_id)) {
    console.warn(`[inbox] approve ${e.event_id} refused: run ${proposal.run_id} has a cancel waiting`);
    return;
  }

  // Rule 1 + 2: approval, the write row (UNIQUE proposal_id) and the write job commit together.
  const writeId = randomUUID();
  await tx.query(`UPDATE proposals SET status = 'approved', decided_by = $2, decided_at = now() WHERE id = $1`, [
    proposal.id,
    e.user_id,
  ]);
  await tx.query(`INSERT INTO writes (id, proposal_id, status) VALUES ($1, $2, 'pending')`, [writeId, proposal.id]);
  await enqueueJob(tx, 'write_record', { write_id: writeId }, proposal.run_id);
  await enqueuePost(tx, proposal.run_id, {
    thread_id: e.thread_id,
    reply_to: proposal.request_event_id,
    kind: 'approved',
    text: `Approved by ${e.user_id}. Writing the change…`,
  });
}

/** Is there a cancel for this request in the inbox (acked, processed or not)? */
export async function hasAckedCancel(
  q: { query: Tx['query'] },
  threadId: string,
  requestEventId: string,
): Promise<boolean> {
  const r = await q.query(
    `SELECT 1 FROM inbox_events WHERE type = 'cancel' AND target_id = $1 AND thread_id = $2 LIMIT 1`,
    [requestEventId, threadId],
  );
  return (r.rowCount ?? 0) > 0;
}

async function handleReject(tx: Tx, e: RejectEvent): Promise<void> {
  const proposal = await lockProposal(tx, e);
  if (!proposal || proposal.status !== 'pending') return;

  await tx.query(`UPDATE proposals SET status = 'rejected', decided_by = $2, decided_at = now() WHERE id = $1`, [
    proposal.id,
    e.user_id,
  ]);
  await enqueuePost(tx, proposal.run_id, {
    thread_id: e.thread_id,
    reply_to: proposal.request_event_id,
    kind: 'rejected',
    text: `Rejected by ${e.user_id}. Nothing was changed.`,
  });
}
