import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import type { System } from './system.js';
import { startSystem } from './system.js';

/** Rule 5: Every event is acknowledged within 3 seconds. */

let s: System;
afterEach(async () => {
  await s.close();
});

function deliveryStats(sys: System) {
  const deliveries = sys.sender.all().flatMap((e) => e.deliveries);
  return {
    count: deliveries.length,
    events: sys.sender.all().length,
    maxMs: Math.max(...deliveries.map((d) => d.latencyMs)),
    notAcked: deliveries.filter((d) => d.status !== 200).length,
  };
}

describe('rule 5 — every event acked within 3 s', () => {
  it('a burst of 300 events while 20 agents are streaming', async () => {
    s = await startSystem({ agent: { minMs: 2_000, maxMs: 3_000 }, cfg: { agentConcurrency: 20, pgPoolSize: 30 } });
    const threads = Array.from({ length: 20 }, () => s.thread());
    await Promise.all(threads.map((t) => s.send(s.message(t))));
    await sleep(300); // agents are streaming now

    await Promise.all(
      Array.from({ length: 300 }, (_, i) => {
        const t = threads[i % threads.length]!;
        return i % 3 === 0 ? s.send(s.message(t)) : s.send(s.approve(t, '00000000-0000-4000-8000-000000000000'));
      }),
    );
    const st = deliveryStats(s);
    expect(st.notAcked).toBe(0);
    expect(st.count).toBe(st.events); // no event needed a redelivery
    expect(st.maxMs).toBeLessThan(3_000);
    await s.idle(20_000); // let every request get its answer before checking all rules
    expect(s.invariants().violations).toEqual([]);
  });

  it('acks stay fast while event processing is slow and holds locks (ingest has its own pool)', async () => {
    s = await startSystem();
    s.hooks.beforeApplyEvent = () => sleep(4_000); // every event takes 4 s to process
    const t = s.thread();
    await Promise.all(Array.from({ length: 50 }, () => s.send(s.message(t))));
    const st = deliveryStats(s);
    expect(st.notAcked).toBe(0);
    expect(st.maxMs).toBeLessThan(3_000);
    s.hooks.beforeApplyEvent = undefined;
  });

  it('acks are independent of the outbound side: chat posts failing, Records API hanging', async () => {
    s = await startSystem({ records: { timeoutAfterApplyRate: 1 } });
    s.chat.failRate = 1;
    const threads = Array.from({ length: 10 }, () => s.thread());
    await Promise.all(threads.map((t) => s.send(s.message(t))));
    await sleep(1_000);
    await Promise.all(threads.map((t) => s.send(s.message(t))));
    const st = deliveryStats(s);
    expect(st.notAcked).toBe(0);
    expect(st.maxMs).toBeLessThan(3_000);
    s.chat.failRate = 0;
  });
});
