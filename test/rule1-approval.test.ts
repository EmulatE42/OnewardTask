import { afterEach, describe, expect, it } from 'vitest';
import { startSystem, type System } from './system.js';

/** Rule 1: No record is written unless a person approves that exact proposal. */

let s: System;
afterEach(async () => {
  expect(s.invariants().violations).toEqual([]);
  await s.close();
});

describe('rule 1 — only approved, exact proposals are written', () => {
  it('no approval → no write', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    await s.proposal(t);
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('approving proposal A writes A — never B in another thread', async () => {
    s = await startSystem();
    const [t1, t2] = [s.thread(), s.thread()];
    await s.send(s.message(t1, "move Priya's start date to 3 March"));
    await s.send(s.message(t2, "move Alex's start date to 9 May"));
    const a = await s.proposal(t1);
    await s.proposal(t2);
    await s.send(s.approve(t1, a));
    await s.post(t1, (p) => p.kind === 'write_applied', 'write_applied');
    await s.idle();

    expect(s.records.log).toEqual([
      expect.objectContaining({ record_id: 'priya', reference: a, if_match: 1, change: { start_date: '2027-03-03' } }),
    ]);
    expect(s.records.records.get('alex')!.version).toBe(1);
  });

  it('what is written is exactly the posted proposal (record, version, change)', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t, "move Sam's start date to 20 June"));
    const post = await s.post(t, (p) => p.kind === 'proposal', 'proposal');
    await s.send(s.approve(t, post.proposal!.id));
    await s.post(t, (p) => p.kind === 'write_applied', 'write_applied');
    const w = s.records.log[0]!;
    expect({ record_id: w.record_id, if_match: w.if_match, change: w.change }).toEqual({
      record_id: post.proposal!.record_id,
      if_match: post.proposal!.expected_version,
      change: post.proposal!.change,
    });
  });

  it('rejected → no write, and a later approve does not revive it', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    const id = await s.proposal(t);
    await s.send(s.reject(t, id));
    await s.post(t, (p) => p.kind === 'rejected', 'rejected');
    await s.send(s.approve(t, id));
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('an approve from a different thread with the right proposal id → no write', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    const id = await s.proposal(t);
    await s.send(s.approve(s.thread('intruder'), id));
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('approves for unknown or malformed proposal ids → no write', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    await s.proposal(t);
    await s.send(s.approve(t, '00000000-0000-4000-8000-000000000000'));
    await s.send(s.approve(t, 'definitely-not-a-uuid'));
    await s.idle();
    expect(s.records.log).toHaveLength(0);
  });

  it('a stale proposal (record changed meanwhile) is not written over the newer data', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    const id = await s.proposal(t);
    s.records.set('priya', { name: 'Priya', start_date: '2027-09-09' }, 5); // someone else edited it
    await s.send(s.approve(t, id));
    await s.post(t, (p) => p.kind === 'write_conflict', 'write_conflict');
    expect(s.records.log).toHaveLength(0);
    expect(s.records.records.get('priya')!.data.start_date).toBe('2027-09-09');
  });
});
