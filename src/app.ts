import express, { type Express } from 'express';
import type { Db } from './db/index.js';
import { ChatEventSchema } from './events.js';

export interface AppDeps {
  /** Dedicated ingest pool (PLAN §5.1) — never shared with workers. */
  db: Db;
}

/**
 * HTTP layer only. Kept separate from server.ts so tests can drive it
 * with supertest without opening a port.
 */
export function createApp({ db }: AppDeps): Express {
  const app = express();
  app.use(express.json({ limit: '100kb' }));

  /**
   * PLAN §5.1 — ingest. One INSERT, then ack. No other logic and no external calls here,
   * so the ack stays far below the 3 s limit (rule 5) even while agents are streaming.
   * - 200 only after the insert committed (ack = durably stored).
   * - Duplicate deliveries hit ON CONFLICT and are acked again (rule 2 starts here).
   *   First delivery wins: a redelivery with the same event_id but different content is ignored.
   * - Invalid body → 400 (assumption: the chat platform does not retry 4xx).
   * - DB error → 500, the chat retries. We never ack what we did not store.
   */
  app.post('/events', async (req, res) => {
    const parsed = ChatEventSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: 'invalid event', issues: parsed.error.issues });
      return;
    }
    const e = parsed.data;
    const targetId = e.type === 'message' ? null : e.target_id;
    await db.query(
      `INSERT INTO inbox_events (event_id, type, thread_id, target_id, payload)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (event_id) DO NOTHING`,
      [e.event_id, e.type, e.thread_id, targetId, JSON.stringify(e)],
    );
    res.sendStatus(200);
  });

  app.get('/health', async (_req, res) => {
    await db.query('SELECT 1');
    res.json({ ok: true });
  });

  // Express 5 forwards rejected promises from async handlers here.
  app.use((err: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const status = (err as { status?: number }).status;
    if (status && status >= 400 && status < 500) {
      res.sendStatus(status); // e.g. malformed JSON
      return;
    }
    console.error('[http] error', err);
    if (!res.headersSent) res.sendStatus(500);
  });

  return app;
}
