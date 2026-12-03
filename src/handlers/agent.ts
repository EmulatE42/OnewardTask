import { randomUUID } from 'node:crypto';
import type { AgentResult } from '../clients.js';
import { errorMessage, withTx, type Tx } from '../db/index.js';
import type { WorkerDeps } from '../deps.js';
import { completeJob, enqueuePost, heartbeat, LeaseLostError, type ClaimedJob } from '../jobs.js';

/**
 * PLAN §5.3 — run the agent for one run.
 *
 * The agent call (5–30 s) happens OUTSIDE any transaction. While it streams we:
 *  - heartbeat the lease (so a live run is not reclaimed),
 *  - poll the run status and abort the stream if it was cancelled.
 * The result is committed with a conditional update (`WHERE status='running'`), so a run that was
 * cancelled meanwhile never gets a proposal and posts nothing (rule 4) — even if polling missed it.
 */
export async function runAgentJob(deps: WorkerDeps, job: ClaimedJob, stopSignal: AbortSignal): Promise<void> {
  const { db, cfg, agent } = deps;
  const runId = String(job.payload.run_id);

  if (job.attempts > 1) {
    // The previous attempt's lease expired: its worker crashed mid-run (or was killed).
    // Decision (PLAN §5.3): do not restart the agent — fail the run and tell the thread.
    // Lock order run → job (PLAN §2): touch the run first, complete (fenced) the job last.
    // The dead worker's stream is gone with it, so a 'cancelling' run can now become 'cancelled'.
    await withTx(db, async (tx) => {
      await failRun(tx, runId, 'Something went wrong while working on this request. Please ask again.');
      await finishCancel(tx, runId);
      await completeJob(tx, job);
    });
    return;
  }

  const { rows } = await db.query<{ status: string; request_text: string; thread_id: string }>(
    `SELECT status, request_text, thread_id FROM runs WHERE id = $1`,
    [runId],
  );
  const run = rows[0];
  if (!run || run.status !== 'running') {
    // Cancelled before we started streaming.
    await withTx(db, async (tx) => {
      await finishCancel(tx, runId);
      await completeJob(tx, job);
    });
    return;
  }

  const cancel = new AbortController();
  let leaseLost = false;
  const loseLease = (why: string): void => {
    if (leaseLost) return;
    leaseLost = true;
    console.error(`[agent] job ${job.id} (run ${runId}): ${why} — stopping the agent`);
    cancel.abort();
  };

  // Self-fencing (rule 3). The lease is certainly valid until lastLeaseOkAt + leaseMs, where
  // lastLeaseOkAt is the local time a successful claim/heartbeat was SENT. If we cannot renew it
  // (DB unreachable, event-loop stall), we stop the agent ourselves at 80% of the lease — before
  // anyone else can reclaim the job, fail the run and let a new run start in this thread.
  // Without this, the old agent stream would keep running next to the new one.
  let lastLeaseOkAt = job.claimedAt;
  const fenceAt = cfg.leaseMs * 0.8;

  const hb = setInterval(() => {
    const sentAt = performance.now();
    Promise.resolve(deps.hooks?.beforeHeartbeat?.(job.id))
      .then(() => heartbeat(db, job, cfg.leaseMs))
      .then((ok) => {
        if (ok) lastLeaseOkAt = Math.max(lastLeaseOkAt, sentAt);
        else loseLease('lease taken over by another worker');
      })
      .catch((err) => console.error(`[agent] heartbeat failed for job ${job.id}: ${errorMessage(err)}`));
  }, cfg.heartbeatMs);

  const poll = setInterval(() => {
    if (performance.now() - lastLeaseOkAt > fenceAt) {
      loseLease('lease could not be renewed in time');
      return;
    }
    db.query<{ status: string }>(`SELECT status FROM runs WHERE id = $1`, [runId])
      .then((r) => {
        if (r.rows[0]?.status !== 'running') cancel.abort();
      })
      .catch(() => {}); // best effort; the conditional update below is the real guard
  }, cfg.cancelPollMs);

  let result: AgentResult | undefined;
  let agentError: unknown;
  try {
    result = await agent.run({ runId, threadId: run.thread_id, text: run.request_text }, AbortSignal.any([cancel.signal, stopSignal]));
  } catch (err) {
    agentError = err;
  } finally {
    clearInterval(hb);
    clearInterval(poll);
  }

  if (stopSignal.aborted) return; // shutting down: leave the lease to expire → recovery fails the run
  if (leaseLost) return; // lease lost or self-fenced: the reclaiming worker fails the run; commit nothing

  try {
    // Lock order run → job (PLAN §2): the run is updated first, the job completed last. The
    // fenced completeJob throws if the lease was lost meanwhile, rolling back the whole transaction.
    await withTx(db, async (tx) => {
      if (!cancel.signal.aborted) {
        if (agentError !== undefined || !result) {
          console.error(`[agent] run ${runId} failed: ${errorMessage(agentError)}`);
          await failRun(tx, runId, 'The assistant could not produce a proposal for this request. Please try rephrasing it.');
        } else {
          await storeProposal(tx, runId, result);
        }
      } // else: the run was cancelled — post nothing
      // The stream has ended (agent.run returned), so a cancelled run may now free its thread.
      await finishCancel(tx, runId);
      await completeJob(tx, job);
    });
  } catch (err) {
    if (err instanceof LeaseLostError) return;
    throw err;
  }
}

async function storeProposal(tx: Tx, runId: string, result: AgentResult): Promise<void> {
  // Rule 4: only a run that is STILL running may become proposed. 0 rows = cancelled meanwhile.
  const upd = await tx.query<{ thread_id: string; request_event_id: string }>(
    `UPDATE runs SET status = 'proposed', updated_at = now()
      WHERE id = $1 AND status = 'running'
      RETURNING thread_id, request_event_id`,
    [runId],
  );
  const run = upd.rows[0];
  if (!run) return;
  const threadId = run.thread_id;

  // The proposal is immutable from here on; an approval refers to exactly this row (rule 1).
  const proposalId = randomUUID();
  await tx.query(
    `INSERT INTO proposals (id, run_id, thread_id, record_id, expected_version, change, status)
     VALUES ($1, $2, $3, $4, $5, $6, 'pending')`,
    [proposalId, runId, threadId, result.record_id, result.expected_version, JSON.stringify(result.change)],
  );
  const changeText = Object.entries(result.change)
    .map(([k, v]) => `${k} → ${JSON.stringify(v)}`)
    .join(', ');
  await enqueuePost(tx, runId, {
    thread_id: threadId,
    reply_to: run.request_event_id,
    kind: 'proposal',
    text: `Proposed change to ${result.record_id} (version ${result.expected_version}): ${changeText}. Approve or reject?`,
    proposal: {
      id: proposalId,
      record_id: result.record_id,
      change: result.change,
      expected_version: result.expected_version,
    },
  });
}

/** 'cancelling' → 'cancelled': only once the agent stream is known to be over (rule 3). */
async function finishCancel(tx: Tx, runId: string): Promise<void> {
  await tx.query(`UPDATE runs SET status = 'cancelled', updated_at = now() WHERE id = $1 AND status = 'cancelling'`, [runId]);
}

async function failRun(tx: Tx, runId: string, text: string): Promise<void> {
  const upd = await tx.query<{ thread_id: string; request_event_id: string }>(
    `UPDATE runs SET status = 'failed', updated_at = now()
      WHERE id = $1 AND status = 'running'
      RETURNING thread_id, request_event_id`,
    [runId],
  );
  const run = upd.rows[0];
  if (run) {
    await enqueuePost(tx, runId, { thread_id: run.thread_id, reply_to: run.request_event_id, kind: 'run_failed', text });
  }
}
