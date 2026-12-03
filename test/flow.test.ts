import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { approve, cancel, createHarness, msg, reject, uid, waitFor, waitIdle, type Harness } from './helpers.js';

/**
 * End-to-end flows through ingest → inbox → jobs → outbox, with in-memory stubs for the
 * agent, Records API and chat. Rule-by-rule tests against the real fakes are in the rule*.test.ts files.
 */

let h: Harness;
beforeEach(async () => {
  h = await createHarness();
});
afterEach(async () => {
  await h.close();
});

async function proposalIn(thread: string): Promise<string> {
  const post = await waitFor(() => h.chat.inThread(thread).find((p) => p.kind === 'proposal'), {
    message: `proposal in ${thread}`,
  });
  return post.proposal!.id;
}

describe('happy path', () => {
  it('message → proposal → approve → exactly one write → done', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);

    await h.send(approve(t, proposalId));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'write_applied'), { message: 'done post' });
    await waitIdle(h.db);

    expect(h.records.log).toHaveLength(1);
    expect(h.records.records.get('priya')).toMatchObject({ version: 2, data: { start_date: '2027-03-03' } });
    expect(h.chat.inThread(t).map((p) => p.kind)).toEqual(['working', 'proposal', 'approved', 'write_applied']);
  });

  it('reject → nothing is written', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);
    await h.send(reject(t, proposalId));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'rejected'));
    await h.send(approve(t, proposalId)); // approve after reject has no effect
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(0);
  });
});

describe('idempotency', () => {
  it('the same approve delivered 10× writes once', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);
    const a = approve(t, proposalId);
    await Promise.all(Array.from({ length: 10 }, () => h.send(a)));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(1);
  });

  it('10 different approve events for one proposal still write once', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);
    await Promise.all(Array.from({ length: 10 }, () => h.send(approve(t, proposalId))));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(1);
  });

  it('timeout after apply → still exactly one write, reported as applied', async () => {
    h.records.timeoutAfterApply = 1;
    const t = uid('t');
    await h.send(msg(t));
    await h.send(approve(t, await proposalIn(t)));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind.startsWith('write_')));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(1);
    expect(h.chat.inThread(t).find((p) => p.kind.startsWith('write_'))!.kind).toBe('write_applied');
  });

  it('timeout after apply without idempotency-key support → still one write (If-Match alone)', async () => {
    h.records.idempotencyKeys = false;
    h.records.timeoutAfterApply = 1;
    const t = uid('t');
    await h.send(msg(t));
    await h.send(approve(t, await proposalIn(t)));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind.startsWith('write_')));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(1);
    expect(h.chat.inThread(t).find((p) => p.kind.startsWith('write_'))!.kind).toBe('write_applied');
  });

  it('record changed since the proposal → conflict, no write', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);
    h.records.records.set('priya', { id: 'priya', data: { start_date: '2027-05-05' }, version: 7 });
    await h.send(approve(t, proposalId));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'write_conflict'));
    expect(h.records.log).toHaveLength(0);
  });
});

describe('busy thread', () => {
  it('a burst of messages starts one run; the rest are told one is in progress', async () => {
    h.agent.delayMs = 300;
    const t = uid('t');
    await Promise.all(Array.from({ length: 5 }, () => h.send(msg(t))));
    await waitFor(() => h.chat.inThread(t).filter((p) => p.kind === 'busy').length === 4, { message: '4 busy posts' });
    const { rows } = await h.db.query(`SELECT status FROM runs WHERE thread_id = $1`, [t]);
    expect(rows).toEqual([{ status: 'running' }]);
  });

  it('other threads are not blocked', async () => {
    h.agent.delayMs = 300;
    const [t1, t2] = [uid('t'), uid('t')];
    await h.send(msg(t1));
    await h.send(msg(t2));
    await waitFor(async () => {
      const { rows } = await h.db.query(`SELECT count(*)::int AS n FROM runs WHERE status = 'running'`);
      return rows[0].n === 2;
    });
  });
});

describe('cancel', () => {
  it('cancel during the agent stream → stream aborted, no proposal, nothing approvable', async () => {
    h.agent.delayMs = 2_000;
    const t = uid('t');
    const m = msg(t);
    await h.send(m);
    await waitFor(() => h.agent.calls.length === 1, { message: 'agent started' });
    await h.send(cancel(t, m.event_id));
    await waitFor(() => h.agent.aborted.length === 1, { message: 'agent aborted' });
    await waitIdle(h.db);

    const kinds = h.chat.inThread(t).map((p) => p.kind);
    expect(kinds).not.toContain('proposal');
    expect(kinds).toContain('cancelled');
    const { rows } = await h.db.query(`SELECT count(*)::int AS n FROM proposals`);
    expect(rows[0].n).toBe(0);
  });

  it('cancel a pending proposal → approve has no effect', async () => {
    const t = uid('t');
    const m = msg(t);
    await h.send(m);
    const proposalId = await proposalIn(t);
    await h.send(cancel(t, m.event_id));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'cancelled'));
    await h.send(approve(t, proposalId));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(0);
  });

  it('cancel arriving before its message (out of order) → run never starts', async () => {
    const t = uid('t');
    const m = msg(t);
    await h.send(cancel(t, m.event_id));
    await waitIdle(h.db);
    await h.send(m);
    await waitIdle(h.db);
    expect(h.agent.calls).toHaveLength(0);
    expect(h.chat.inThread(t).map((p) => [p.kind, p.run_id])).toEqual([['cancelled', null]]);
    const { rows } = await h.db.query(`SELECT status FROM runs WHERE thread_id = $1`, [t]);
    expect(rows).toEqual([{ status: 'cancelled' }]);
  });

  it('cancel after approval is too late; the write still happens once', async () => {
    const t = uid('t');
    const m = msg(t);
    await h.send(m);
    await h.send(approve(t, await proposalIn(t)));
    await waitFor(() => h.chat.inThread(t).find((p) => p.kind === 'approved'));
    await h.send(cancel(t, m.event_id));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(1);
    expect(h.chat.inThread(t).map((p) => p.kind)).toContain('cancel_too_late');
  });
});

describe('approve guards', () => {
  it('an approve from another thread carrying the proposal id does nothing', async () => {
    const t = uid('t');
    await h.send(msg(t));
    const proposalId = await proposalIn(t);
    await h.send(approve(uid('other'), proposalId));
    await waitIdle(h.db);
    expect(h.records.log).toHaveLength(0);
  });

  it('an approve with a garbage target id does nothing and does not poison the inbox', async () => {
    await h.send(approve(uid('t'), 'not-a-uuid'));
    await waitIdle(h.db);
    const { rows } = await h.db.query(`SELECT processed_at IS NOT NULL AS done, dead_at FROM inbox_events`);
    expect(rows).toEqual([{ done: true, dead_at: null }]);
  });
});

describe('outbox', () => {
  it('retries a failed chat post', async () => {
    h.chat.failNext = 2;
    const t = uid('t');
    await h.send(msg(t));
    await proposalIn(t);
    await waitIdle(h.db);
    // Order is not guaranteed after a retry: the proposal may overtake the delayed "working" post.
    expect(h.chat.inThread(t).map((p) => p.kind).sort()).toEqual(['proposal', 'working']);
  });
});
