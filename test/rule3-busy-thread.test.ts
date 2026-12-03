import { afterEach, describe, expect, it } from 'vitest';
import { startSystem, type System } from './system.js';

/**
 * Rule 3: A thread has at most one agent run at a time. A new request in a busy thread does not
 * start a run; the thread is told one is in progress.
 */

let s: System;
afterEach(async () => {
  expect(s.invariants().violations).toEqual([]);
  await s.close();
});

describe('rule 3 — one agent run per thread', () => {
  it('a burst of 5 messages → one run; the other 4 are told one is in progress', async () => {
    s = await startSystem({ agent: { minMs: 600, maxMs: 800 } });
    const t = s.thread();
    const burst = Array.from({ length: 5 }, () => s.message(t));
    await Promise.all(burst.map((e) => s.send(e)));
    await s.proposal(t);
    await s.idle();

    expect(s.agent.calls.filter((c) => c.thread_id === t)).toHaveLength(1);
    const busy = s.chat.inThread(t).filter((p) => p.kind === 'busy');
    expect(busy).toHaveLength(4);
    // every request got an answer: the started one "working", the others "busy"
    const started = s.chat.inThread(t).find((p) => p.kind === 'working')!.reply_to;
    expect(new Set([started, ...busy.map((p) => p.reply_to)])).toEqual(new Set(burst.map((e) => e.event_id)));
  });

  it('after the run finishes, a new request in the thread starts a new run', async () => {
    s = await startSystem();
    const t = s.thread();
    await s.send(s.message(t));
    await s.proposal(t);
    await s.send(s.message(t, "move Alex's start date to 1 May"));
    await s.post(t, (p) => p.kind === 'proposal' && p.proposal!.record_id === 'alex', 'second proposal');
    expect(s.agent.calls.filter((c) => c.thread_id === t)).toHaveLength(2);
    expect(s.kinds(t)).not.toContain('busy');
  });

  it('threads do not block each other: 10 threads with bursts run in parallel, one stream each', async () => {
    s = await startSystem({ agent: { minMs: 500, maxMs: 700 }, cfg: { agentConcurrency: 10, pgPoolSize: 30 } });
    const threads = Array.from({ length: 10 }, () => s.thread());
    await Promise.all(threads.flatMap((t) => Array.from({ length: 3 }, () => s.send(s.message(t)))));
    await Promise.all(threads.map((t) => s.proposal(t)));
    await s.idle();

    expect(s.agent.violations).toEqual([]);
    for (const t of threads) {
      expect(s.agent.calls.filter((c) => c.thread_id === t)).toHaveLength(1);
      expect(s.kinds(t).filter((k) => k === 'busy')).toHaveLength(2);
    }
    // they really overlapped in time (parallel, not serialized)
    const starts = s.agent.calls.map((c) => c.started);
    expect(Math.max(...starts) - Math.min(...starts)).toBeLessThan(500);
  });

  it('a cancelled run keeps the thread busy until its agent stream has really stopped', async () => {
    // Regression (found by the crash test under load): the cancel used to free the thread at once,
    // while the old stream only stopped at its next status poll — a new request could start a
    // second stream in parallel. Slow cancel polling makes that window large here.
    s = await startSystem({
      agent: { minMs: 3_000, maxMs: 3_000 },
      cfg: { leaseMs: 10_000, heartbeatMs: 3_000, cancelPollMs: 1_500 },
    });
    const t = s.thread();
    const m1 = s.message(t);
    await s.send(m1);
    await s.post(t, (p) => p.kind === 'working', 'working');
    await s.send(s.cancel(t, m1.event_id));
    await s.post(t, (p) => p.kind === 'cancelled', 'cancelled');

    const m2 = s.message(t); // old stream is still running
    await s.send(m2);
    await s.post(t, (p) => p.kind === 'busy' && p.reply_to === m2.event_id, 'busy reply to the second request');

    await s.idle(); // the old stream stops at its next poll, the run becomes 'cancelled'
    expect(s.agent.calls[0]!.outcome).toBe('aborted');
    s.agent.opts.minMs = s.agent.opts.maxMs = 200;
    await s.send(s.message(t));
    await s.proposal(t);
    expect(s.agent.violations).toEqual([]);
  });

  it('a failed agent run frees the thread', async () => {
    s = await startSystem({ agent: { errorRate: 1 } });
    const t = s.thread();
    await s.send(s.message(t));
    await s.post(t, (p) => p.kind === 'run_failed', 'run_failed');
    s.agent.opts.errorRate = 0;
    await s.send(s.message(t));
    await s.proposal(t);
  });
});
