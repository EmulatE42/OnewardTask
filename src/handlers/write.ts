import type { RecordView } from '../clients.js';
import { errorMessage, withTx } from '../db/index.js';
import type { WorkerDeps } from '../deps.js';
import { backoffMs, completeJob, enqueuePost, LeaseLostError, retryJob, type ClaimedJob } from '../jobs.js';

interface WriteRow {
  write_status: string;
  proposal_id: string;
  proposal_status: string;
  run_id: string;
  request_event_id: string;
  thread_id: string;
  record_id: string;
  expected_version: number;
  change: Record<string, unknown>;
}

type Final = 'applied' | 'conflict' | 'failed' | 'unknown';
type Resolution = { final: Final; detail?: string } | { retry: string };

/**
 * PLAN §5.4 — write an approved proposal to the Records API.
 *
 * Safety (rule 2) rests on If-Match alone: once our write is applied, the version has moved, so
 * every retry with `If-Match: expected_version` gets 409 and can never apply a second time.
 * Idempotency-Key is sent as an optional extra. Reading the record back is only used to tell the
 * user the right outcome, never to decide whether another attempt is safe.
 *
 * A crash anywhere here → lease expires → the job is reclaimed and runs this same logic again.
 */
export async function runWriteJob(deps: WorkerDeps, job: ClaimedJob): Promise<void> {
  const { db, cfg } = deps;
  const writeId = String(job.payload.write_id);

  const { rows } = await db.query<WriteRow>(
    `SELECT w.status AS write_status, p.id AS proposal_id, p.status AS proposal_status, p.run_id,
            r.request_event_id, p.thread_id, p.record_id, p.expected_version, p.change
       FROM writes w JOIN proposals p ON p.id = w.proposal_id JOIN runs r ON r.id = p.run_id
      WHERE w.id = $1`,
    [writeId],
  );
  const w = rows[0];
  if (!w || w.write_status !== 'pending') {
    await withTx(db, (tx) => completeJob(tx, job)); // already finished by an earlier attempt
    return;
  }
  if (w.proposal_status !== 'approved') {
    // Cannot happen (approval and the write row commit together); refuse loudly rather than write.
    console.error(`[write] refusing write ${writeId}: proposal ${w.proposal_id} is ${w.proposal_status}`);
    await finish(deps, job, writeId, w, { final: 'failed', detail: 'proposal not approved' });
    return;
  }

  const resolution = await attemptWrite(deps, writeId, w);

  if ('retry' in resolution) {
    if (job.attempts >= cfg.maxWriteAttempts) {
      // We only retry when the outcome is uncertain, so giving up means "we don't know" —
      // never claim "nothing was changed" here. (Still at most one write: If-Match.)
      await finish(deps, job, writeId, w, { final: 'unknown', detail: resolution.retry });
    } else {
      await retryJob(db, job, backoffMs(job.attempts), resolution.retry);
    }
    return;
  }
  await finish(deps, job, writeId, w, resolution);
}

async function attemptWrite(deps: WorkerDeps, writeId: string, w: WriteRow): Promise<Resolution> {
  const out = await deps.records.put(w.record_id, {
    expectedVersion: w.expected_version,
    idempotencyKey: writeId,
    reference: w.proposal_id,
    change: w.change,
  });
  switch (out.kind) {
    case 'ok':
      return { final: 'applied' };
    case 'not_found':
      return { final: 'failed', detail: 'record not found' };
    case 'conflict':
      // Either the record changed since the proposal, or an earlier attempt of ours landed.
      return readBack(deps, writeId, w, 'conflict');
    case 'unknown':
      // Timeout / network error: the write may or may not have been applied. Never retry blindly.
      return readBack(deps, writeId, w, out.error);
  }
}

async function readBack(deps: WorkerDeps, writeId: string, w: WriteRow, cause: string): Promise<Resolution> {
  let rec: RecordView | null;
  try {
    rec = await deps.records.get(w.record_id);
  } catch (err) {
    return { retry: `${cause}; read-back failed: ${errorMessage(err)}` };
  }
  if (!rec) return { final: 'failed', detail: 'record not found' };
  if (looksLikeOurWrite(rec, writeId, w)) return { final: 'applied' };
  if (rec.version === w.expected_version) {
    // Not applied. Retrying is safe: If-Match still guards against a late-landing earlier attempt.
    return { retry: cause };
  }
  // Version moved and it was not us → someone else changed the record since the proposal.
  // Known limitation (PLAN §5.4): if our write landed and someone else wrote right after, we land
  // here too and report "conflict" although our change was applied. Rules still hold.
  return { final: 'conflict' };
}

function looksLikeOurWrite(rec: RecordView, writeId: string, w: WriteRow): boolean {
  if (rec.last_write_key !== undefined && rec.last_write_key !== null) return rec.last_write_key === writeId;
  // Records API without idempotency keys: best effort — exactly one version later and our values.
  return (
    rec.version === w.expected_version + 1 &&
    Object.entries(w.change).every(([k, v]) => JSON.stringify(rec.data[k]) === JSON.stringify(v))
  );
}

async function finish(
  deps: WorkerDeps,
  job: ClaimedJob,
  writeId: string,
  w: WriteRow,
  r: { final: Final; detail?: string },
): Promise<void> {
  const texts: Record<Final, string> = {
    applied: `Done ✅ ${w.record_id} was updated.`,
    conflict: `Not written: ${w.record_id} was changed by someone else after the proposal was made. Please ask again.`,
    failed: `Could not write the change to ${w.record_id}${r.detail ? ` (${r.detail})` : ''}. Nothing was changed.`,
    unknown:
      `Could not confirm whether the change to ${w.record_id} was applied (the records system did not respond). ` +
      'It was written at most once. Please check the record before asking again.',
  };
  const text = texts[r.final];
  try {
    await withTx(deps.db, async (tx) => {
      const upd = await tx.query(
        `UPDATE writes SET status = $2, attempts = $3, last_error = $4, updated_at = now()
          WHERE id = $1 AND status = 'pending'`,
        [writeId, r.final, job.attempts, r.detail ?? null],
      );
      if (upd.rowCount === 1) {
        await enqueuePost(tx, w.run_id, { thread_id: w.thread_id, reply_to: w.request_event_id, kind: `write_${r.final}`, text });
      }
      await completeJob(tx, job); // fenced; last, consistent with the run → job lock order
    });
  } catch (err) {
    if (err instanceof LeaseLostError) return; // the reclaiming worker will resolve it the same way
    throw err;
  }
}
