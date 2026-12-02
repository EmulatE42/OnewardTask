import request from 'supertest';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createHarness, msg, uid, type Harness } from './helpers.js';

let h: Harness;
beforeEach(async () => {
  h = await createHarness({ worker: false }); // ingest only — nothing processes the inbox
});
afterEach(async () => {
  await h.close();
});

describe('POST /events (PLAN §5.1)', () => {
  it('stores a valid event and acks 200', async () => {
    const e = msg('t1');
    const res = await h.send(e);
    expect(res.status).toBe(200);
    const { rows } = await h.db.query('SELECT event_id, type, thread_id, processed_at FROM inbox_events');
    expect(rows).toEqual([{ event_id: e.event_id, type: 'message', thread_id: 't1', processed_at: null }]);
  });

  it('acks duplicates but stores the event once', async () => {
    const e = msg('t1');
    const results = await Promise.all(Array.from({ length: 10 }, () => h.send(e)));
    expect(results.map((r) => r.status)).toEqual(Array(10).fill(200));
    const { rows } = await h.db.query('SELECT count(*)::int AS n FROM inbox_events');
    expect(rows[0].n).toBe(1);
  });

  it('rejects invalid events with 400 and stores nothing', async () => {
    const bad = [
      { event_id: 'x', type: 'message', thread_id: 't1', user_id: 'u' }, // no text
      { event_id: 'x', type: 'approve', thread_id: 't1', user_id: 'u' }, // no target_id
      { event_id: 'x', type: 'delete_everything', thread_id: 't1', user_id: 'u' },
      { type: 'message', thread_id: 't1', user_id: 'u', text: 'hi' }, // no event_id
    ];
    for (const b of bad) expect((await h.send(b)).status).toBe(400);
    const { rows } = await h.db.query('SELECT count(*)::int AS n FROM inbox_events');
    expect(rows[0].n).toBe(0);
  });

  it('answers malformed JSON with 400', async () => {
    const res = await request(h.app).post('/events').set('content-type', 'application/json').send('{not json');
    expect(res.status).toBe(400);
  });

  it('acks a burst of 200 events well within 3 s each (rule 5)', async () => {
    const started = Date.now();
    const latencies = await Promise.all(
      Array.from({ length: 200 }, async (_, i) => {
        const t0 = Date.now();
        const res = await h.send(msg(`t${i % 5}`, uid('burst')));
        expect(res.status).toBe(200);
        return Date.now() - t0;
      }),
    );
    expect(Math.max(...latencies)).toBeLessThan(3_000);
    expect(Date.now() - started).toBeLessThan(3_000);
  });
});
