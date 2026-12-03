import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import { approve, cancel, createHarness, msg, uid, waitFor, waitIdle, type Harness } from './helpers.js';

/**
 * Tests for the holes found in the rule-by-rule review: self-fencing (rule 3), cancel never
 * dropped + acked cancel wins (rule 4), honest write outcome, poison events.
 */

let h: Harness;
afterEach(async () => {
  await h.close();
});

async function proposalIn(thread: string): Promise<string> {
  const post = await waitFor(() => h.chat.inThread(thread).find((p) => p.kind === 'proposal'), {
    message: `proposal in ${thread}`,
  });
  return post.proposal!.id;
}

async function inboxRow(eventId: string) {
  const { rows } = await h.db.query(
    `SELECT attempts, processed_at IS NOT NULL AS processed, dead_at IS NOT NULL AS dead
       FROM inbox_events WHERE event_id = $1`,
    [eventId],
  );
  return rows[0] as { attempts: number; processed: boolean; dead: boolean } | undefined;
}

/** Make processing of one event fail while `blocked()` is true (simulated transient DB error). */
function failEventWhile(eventId: string, blocked: () => boolean): void {
  h.hooks.beforeApplyEvent = async (id) => {
    if (id === eventId && blocked()) throw new Error('simulated transient failure');
  };
}

describe('rule 3 — self-fencing when the lease cannot be renewed', () => {
  it('stops the agent before the lease can be reclaimed, so two runs never stream in one thread', async () => {
    h = await createHarness({ cfg: { leaseMs: 1_000, heartbeatMs: 300, cancelPollMs: 50 } });
    h.agent.delayMs = 10_000;
    let dbDown = true;
    h.hooks.beforeHeartbeat = async () => {
      if (dbDown) throw new Error('simulated: DB unreachable for heartbeats');
    };

    const t = uid('t');
    await h.send(msg(t));
    await waitFor(() => h.agent.calls.length === 1, { message: 'agent started' });

    // The agent is stopped by self-fencing (~800 ms) while the run/job are still 'running',
    // i.e. before anyone could reclaim the job (lease = 1000 ms).
    await waitFor(() => h.agent.aborted.length === 1, { timeoutMs: 2_000, message: 'self-fenced' });
    const { rows } = await h.db.query(
      `SELECT r.status AS run, j.status AS job FROM runs r JOIN jobs j ON j.run_id = r.id AND j.kind = 'run_agent'
        WHERE r.thread_id = $1`,
      [t],
    );
    expect(rows).toEqual([{ run: 'running', job: 'running' }]);

    // After the lease expires the job is reclaimed and the run failed; the thread is free again.
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'run_failed'), { message: 'run failed' });
    dbDown = false;
    h.agent.delayMs = 50;
    await h.send(msg(t));
    await proposalIn(t);

    expect(h.agent.calls).toHaveLength(2);
    expect(h.agent.maxActive).toBe(1);
  });
});

describe('rule 4 — a cancel is never dropped, and an acked cancel always wins', () => {
  it('a cancel that keeps failing is retried past MAX_EVENT_ATTEMPTS instead of being marked dead', async () => {
    h = await createHarness({ cfg: { maxEventAttempts: 3 } });
    h.agent.delayMs = 4_000;
    const t = uid('t');
    const m = msg(t);
    const c = cancel(t, m.event_id);
    let failures = 0;
    failEventWhile(c.event_id, () => failures++ < 5);

    await h.send(m);
    await waitFor(() => h.agent.calls.length === 1);
    await h.send(c);

    await waitFor(async () => (await inboxRow(c.event_id))?.processed, { timeoutMs: 4_000, message: 'cancel applied' });
    expect(await inboxRow(c.event_id)).toEqual({ attempts: 5, processed: true, dead: false });
    await waitFor(() => h.agent.aborted.length === 1, { message: 'agent aborted' });
    await waitIdle(h.db);
    expect(h.chat.inThread(t).map((p) => p.kind)).not.toContain('proposal');
  });

  it('an approve processed while the earlier cancel is still waiting is refused', async () => {
    h = await createHarness();
    const t = uid('t');
    const m = msg(t);
    const c = cancel(t, m.event_id);
    await h.send(m);
    const proposalId = await proposalIn(t);

    let blocked = true;
    failEventWhile(c.event_id, () => blocked);
    await h.send(c); // acked, but cannot be applied yet
    const a = approve(t, proposalId);
    await h.send(a); // arrives after the cancel, but gets processed first

    await waitFor(async () => (await inboxRow(a.event_id))?.processed, { message: 'approve processed' });
    blocked = false;
    await waitIdle(h.db, 8_000);

    expect(h.records.log).toHaveLength(0);
    const { rows } = await h.db.query(`SELECT status FROM proposals WHERE id = $1`, [proposalId]);
    expect(rows).toEqual([{ status: 'cancelled' }]);
  });

  it('posts of a run are held while its cancel is waiting, then dropped when it applies', async () => {
    h = await createHarness();
    h.agent.delayMs = 300;
    const t = uid('t');
    const m = msg(t);
    const c = cancel(t, m.event_id);
    let blocked = true;
    failEventWhile(c.event_id, () => blocked);

    await h.send(m);
    await waitFor(() => h.agent.calls.length === 1);
    await h.send(c);

    // The agent finishes while the cancel cannot be applied: the run becomes 'proposed' and the
    // proposal post is enqueued — but it must not be sent.
    await waitFor(async () => (await h.db.query(`SELECT 1 FROM proposals`)).rowCount === 1, { message: 'proposal stored' });
    await sleep(400);
    expect(h.chat.inThread(t).map((p) => p.kind)).not.toContain('proposal');

    blocked = false;
    await waitIdle(h.db, 8_000);
    expect(h.chat.inThread(t).map((p) => p.kind)).not.toContain('proposal');
    const { rows } = await h.db.query(`SELECT status FROM proposals`);
    expect(rows).toEqual([{ status: 'cancelled' }]);
  });
});

describe('poison events', () => {
  it('a non-cancel event that always fails becomes dead and does not block its thread', async () => {
    h = await createHarness({ cfg: { maxEventAttempts: 3 } });
    const t = uid('t');
    const bad = msg(t);
    failEventWhile(bad.event_id, () => true);

    await h.send(bad);
    await waitFor(async () => (await inboxRow(bad.event_id))?.dead, { timeoutMs: 3_000, message: 'event dead' });
    expect(await inboxRow(bad.event_id)).toEqual({ attempts: 3, processed: false, dead: true });

    await h.send(msg(t));
    await proposalIn(t);
  });
});

describe('write outcome reporting', () => {
  it('when the outcome cannot be determined, the user is told so — not "nothing was changed"', async () => {
    h = await createHarness({ cfg: { maxWriteAttempts: 3 } });
    h.records.timeoutBeforeApply = Number.POSITIVE_INFINITY;
    h.records.failGets = true;
    const t = uid('t');
    await h.send(msg(t));
    await h.send(approve(t, await proposalIn(t)));

    const post = await waitFor(() => h.chat.inThread(t).find((p) => p.kind.startsWith('write_')), {
      timeoutMs: 5_000,
      message: 'write outcome post',
    });
    expect(post.kind).toBe('write_unknown');
    expect(post.text).not.toMatch(/nothing was changed/i);
    const { rows } = await h.db.query(`SELECT status, attempts FROM writes`);
    expect(rows).toEqual([{ status: 'unknown', attempts: 3 }]);
  });
});
