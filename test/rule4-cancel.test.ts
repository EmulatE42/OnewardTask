import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from './helpers.js';
import { startSystem, type System } from './system.js';

/** Rule 4: A cancelled run posts nothing more, and its proposal cannot be approved. */

let s: System;
afterEach(async () => {
  expect(s.invariants().violations).toEqual([]);
  await s.close();
});

async function runStatus(sys: System, thread: string): Promise<string[]> {
  const { rows } = await sys.db.query<{ status: string }>(`SELECT status FROM runs WHERE thread_id = $1`, [thread]);
  return rows.map((r) => r.status);
}

describe('rule 4 — cancel', () => {
  it('cancel during the agent stream → stream stopped, nothing more posted, nothing to approve', async () => {
    s = await startSystem({ agent: { minMs: 3_000, maxMs: 3_000 } });
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    await s.post(t, (p) => p.kind === 'working', 'working');
    await s.send(s.cancel(t, m.event_id));
    await s.post(t, (p) => p.kind === 'cancelled', 'cancelled');
    await s.idle();

    expect(s.agent.calls[0]!.outcome).toBe('aborted');
    expect(s.kinds(t)).toEqual(['working', 'cancelled']);
    expect(await runStatus(s, t)).toEqual(['cancelled']);
  });

  it('a run cancelled while the agent keeps going (abort not noticed yet) still produces no proposal', async () => {
    // Cancel polling slower than the agent: the stream finishes normally, and only the conditional
    // update (WHERE status='running') stops the proposal.
    s = await startSystem({
      agent: { minMs: 400, maxMs: 500 },
      cfg: { leaseMs: 10_000, heartbeatMs: 3_000, cancelPollMs: 1_900 },
    });
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    await s.post(t, (p) => p.kind === 'working', 'working');
    await s.send(s.cancel(t, m.event_id));
    await waitFor(() => s.agent.calls[0]?.outcome, { message: 'agent finished' });
    await s.idle();

    expect(s.agent.calls[0]!.outcome).toBe('result');
    expect(s.kinds(t)).not.toContain('proposal');
    const { rows } = await s.db.query(`SELECT count(*)::int AS n FROM proposals`);
    expect(rows[0].n).toBe(0);
  });

  it('cancel a pending proposal → a later approve does not write', async () => {
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    const id = await s.proposal(t);
    await s.send(s.cancel(t, m.event_id));
    await s.post(t, (p) => p.kind === 'cancelled', 'cancelled');
    await s.send(s.approve(t, id));
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('cancel and approve sent back to back → the cancel wins, no write', async () => {
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    const id = await s.proposal(t);
    await s.send(s.cancel(t, m.event_id));
    await s.send(s.approve(t, id));
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('cancel delivered before its message (out of order) → no run, no posts', async () => {
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    await s.send(s.cancel(t, m.event_id));
    await s.idle();
    await s.send(m);
    await s.idle();
    expect(s.agent.calls).toHaveLength(0);
    expect(s.kinds(t)).toEqual(['cancelled']); // only the thread-level confirmation, nothing from the run
    expect(await runStatus(s, t)).toEqual(['cancelled']);
  });

  it('cancel processed before its message although acked after it → the request still gets an answer', async () => {
    // Regression (found by the random crash test): after a restart the message and its cancel
    // were both waiting in the inbox and the cancel was processed first. The run was correctly
    // never started — but nothing at all was posted, so the user got no answer.
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    let failedOnce = false;
    s.hooks.beforeApplyEvent = async (id) => {
      if (id === m.event_id && !failedOnce) {
        failedOnce = true;
        throw new Error('simulated: message processing delayed'); // retried with backoff
      }
    };
    await s.send(m);
    await waitFor(() => failedOnce, { message: 'message attempt failed' });
    await s.send(s.cancel(t, m.event_id)); // acked AFTER the message, processed BEFORE it
    await s.idle();

    expect(s.agent.calls).toHaveLength(0);
    expect(await runStatus(s, t)).toEqual(['cancelled']);
    expect(s.chat.inThread(t).map((p) => [p.kind, p.reply_to, p.run_id])).toEqual([['cancelled', m.event_id, null]]);
  });

  it('cancel after approval is too late: the write happens once and the thread is told', async () => {
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    await s.send(s.approve(t, await s.proposal(t)));
    await s.post(t, (p) => p.kind === 'approved', 'approved');
    await s.send(s.cancel(t, m.event_id));
    await s.post(t, (p) => p.kind === 'cancel_too_late', 'cancel_too_late');
    await s.idle();
    expect(s.records.log).toHaveLength(1);
  });

  it('race (PLAN §5.2): cancel processed while its message is mid-transaction → the cancel is not lost', async () => {
    // Forces the interleaving that loses a cancel without the per-thread advisory lock: the
    // message transaction has checked "no cancel yet" and is about to insert the run when the
    // cancel is acked and picked up by the second inbox loop.
    s = await startSystem({ agent: { minMs: 300, maxMs: 300 }, cfg: { inboxConcurrency: 2 } });
    const t = s.thread();
    const m = s.message(t);
    let inHook = false;
    s.hooks.afterCancelCheck = async (eventId) => {
      if (eventId !== m.event_id) return;
      inHook = true;
      await sleep(500);
    };
    await s.send(m);
    await waitFor(() => inHook, { message: 'message tx paused after the cancel check' });
    await s.send(s.cancel(t, m.event_id));
    await s.idle();

    expect(await runStatus(s, t)).toEqual(['cancelled']);
    expect(s.kinds(t)).not.toContain('proposal');
    for (const c of s.agent.calls) expect(c.outcome).toBe('aborted');
  });

  it('race (PLAN §5.5): cancel while the proposal post is in flight → sent before the cancel, nothing after', async () => {
    s = await startSystem();
    const t = s.thread();
    const m = s.message(t);
    let inFlight = false;
    s.hooks.beforeChatPost = async (jobId) => {
      const { rows } = await s.db.query(`SELECT payload->>'kind' AS kind FROM jobs WHERE id = $1`, [jobId]);
      if (rows[0]?.kind !== 'proposal') return;
      inFlight = true;
      await sleep(500); // the dispatcher holds the job row lock during this "slow chat call"
    };
    await s.send(m);
    await waitFor(() => inFlight, { message: 'proposal post in flight' });
    await s.send(s.cancel(t, m.event_id));
    await s.post(t, (p) => p.kind === 'cancelled', 'cancelled');
    const id = (await s.post(t, (p) => p.kind === 'proposal', 'proposal')).proposal!.id;
    await s.send(s.approve(t, id));
    await s.idle();

    // The in-flight proposal went out (before the cancel committed); the cancel confirmation after it.
    const posts = s.chat.inThread(t);
    const proposal = posts.find((p) => p.kind === 'proposal')!;
    const cancelled = posts.find((p) => p.kind === 'cancelled')!;
    expect(proposal.received_at).toBeLessThanOrEqual(cancelled.received_at);
    expect(s.records.log).toHaveLength(0); // ...but it can no longer be approved
    expect(await runStatus(s, t)).toEqual(['cancelled']);
  });

  it('chat outage: posts queued for a run are never delivered once the run is cancelled', async () => {
    s = await startSystem();
    s.chat.failRate = 1; // chat is down: "working" and the proposal pile up in the outbox
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    await waitFor(
      async () => (await s.db.query(`SELECT 1 FROM jobs WHERE kind = 'post_message' AND payload->>'kind' = 'proposal'`)).rowCount === 1,
      { message: 'proposal post queued' },
    );
    await s.send(s.cancel(t, m.event_id));
    await waitFor(async () => (await runStatus(s, t))[0] === 'cancelled', { message: 'run cancelled' });
    s.chat.failRate = 0; // chat is back
    await s.idle();

    expect(s.kinds(t)).toEqual(['cancelled']); // only the cancel confirmation; nothing from the run
  });

  it('duplicate cancels are harmless', async () => {
    s = await startSystem({ agent: { minMs: 2_000, maxMs: 2_000 } });
    const t = s.thread();
    const m = s.message(t);
    await s.send(m);
    await s.post(t, (p) => p.kind === 'working', 'working');
    const c = s.cancel(t, m.event_id);
    await Promise.all([s.send(c), s.send(c), s.send(s.cancel(t, m.event_id))]);
    await s.idle();
    expect(s.kinds(t).filter((k) => k === 'cancelled')).toHaveLength(1);
  });
});
