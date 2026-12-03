import { afterEach, describe, expect, it } from 'vitest';
import { startSystem, type System } from './system.js';

/** Rule 2: One approval writes at most once, however many times its event is delivered. */

let s: System;
afterEach(async () => {
  expect(s.invariants().violations).toEqual([]);
  await s.close();
});

async function approveAndWait(
  sys: System,
  opts: { copies?: number; distinct?: number; person?: string } = {},
): Promise<string> {
  const t = sys.thread();
  await sys.send(sys.message(t, `move ${opts.person ?? 'Priya'}'s start date to 3 March`));
  const id = await sys.proposal(t);
  const a = sys.approve(t, id);
  await Promise.all([
    ...Array.from({ length: opts.copies ?? 1 }, () => sys.send(a)),
    ...Array.from({ length: opts.distinct ?? 0 }, () => sys.send(sys.approve(t, id))),
  ]);
  await sys.post(t, (p) => p.kind.startsWith('write_'), 'write outcome', 10_000);
  await sys.idle();
  return t;
}

describe('rule 2 — at most one write per approval', () => {
  it('the same approve event delivered 10× concurrently → one write', async () => {
    s = await startSystem();
    await approveAndWait(s, { copies: 10 });
    expect(s.records.log).toHaveLength(1);
  });

  it('several different approve events for the same proposal → one write', async () => {
    s = await startSystem();
    await approveAndWait(s, { distinct: 5 });
    expect(s.records.log).toHaveLength(1);
  });

  it('the platform randomly redelivers every event → one write per proposal', async () => {
    s = await startSystem({ duplicateRate: 1 });
    // different records — two proposals for the same record version would (correctly) conflict
    await Promise.all([approveAndWait(s, { copies: 2, person: 'Priya' }), approveAndWait(s, { copies: 2, person: 'Alex' })]);
    expect(s.records.log).toHaveLength(2);
    expect(new Set(s.records.log.map((w) => w.reference)).size).toBe(2);
  });

  it('write times out AFTER it was applied → still one write, reported as done', async () => {
    s = await startSystem({ records: { timeoutAfterApplyRate: 1 } });
    const t = await approveAndWait(s);
    expect(s.records.log).toHaveLength(1);
    expect(s.kinds(t)).toContain('write_applied');
  });

  it('same, with a Records API that ignores idempotency keys (If-Match alone)', async () => {
    s = await startSystem({ records: { timeoutAfterApplyRate: 1, idempotencyKeys: false } });
    const t = await approveAndWait(s);
    expect(s.records.log).toHaveLength(1);
    expect(s.kinds(t)).toContain('write_applied');
  });

  it('write times out BEFORE it was applied → retried, then exactly one write', async () => {
    s = await startSystem({ records: { timeoutBeforeApplyRate: 0.6 }, seed: 7 });
    const t = await approveAndWait(s);
    expect(s.records.log).toHaveLength(1);
    expect(s.kinds(t)).toContain('write_applied');
  });

  it('flaky Records API under load: 8 approvals, each written at most once', async () => {
    s = await startSystem({ records: { timeoutAfterApplyRate: 0.4, timeoutBeforeApplyRate: 0.2, idempotencyKeys: false }, duplicateRate: 0.5 });
    const people = ['Priya', 'Alex', 'Sam', 'Maria', 'Li', 'Omar', 'Noor', 'Jonas'];
    await Promise.all(
      people.map(async (name) => {
        const t = s.thread();
        await s.send(s.message(t, `move ${name}'s start date to 3 March`));
        const id = await s.proposal(t);
        await Promise.all([s.send(s.approve(t, id)), s.send(s.approve(t, id))]);
        await s.post(t, (p) => p.kind.startsWith('write_'), 'write outcome', 15_000);
      }),
    );
    await s.idle(15_000);
    const refs = s.records.log.map((w) => w.reference);
    expect(new Set(refs).size).toBe(refs.length);
  });
});
