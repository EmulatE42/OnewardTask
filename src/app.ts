import express, { type Express } from 'express';
import type { Db } from './db/index.js';

export interface AppDeps {
  db: Db;
}

/**
 * HTTP layer only. Kept separate from server.ts so tests can drive it
 * with supertest without opening a port.
 * POST /events (ingest) is added in the next step (PLAN §5.1).
 */
export function createApp({ db }: AppDeps): Express {
  const app = express();
  app.use(express.json({ limit: '100kb' }));

  app.get('/health', async (_req, res) => {
    await db.query('SELECT 1');
    res.json({ ok: true });
  });

  // Express 5 forwards rejected promises from async handlers here.
  app.use((err: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    console.error('[http] error', err);
    if (!res.headersSent) res.sendStatus(500);
  });

  return app;
}
