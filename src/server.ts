import { createApp } from './app.js';
import { httpAgentClient, httpChatClient, httpRecordsClient } from './clients.js';
import { loadConfig } from './config.js';
import { createPool, migrate } from './db/index.js';
import { startWorker } from './worker.js';

async function main(): Promise<void> {
  const cfg = loadConfig();

  // Two pools: ingest has its own, so busy workers can never delay an ack (rule 5).
  // Ingest fails fast (→ 500, chat retries) instead of hanging past the 3 s limit.
  const ingestDb = createPool(cfg.databaseUrl, {
    max: cfg.ingestPoolSize,
    connectionTimeoutMillis: 1_000,
    statementTimeoutMs: 1_500,
  });
  const workerDb = createPool(cfg.databaseUrl, { max: cfg.pgPoolSize });
  await migrate(workerDb);

  const app = createApp({ db: ingestDb });
  const server = app.listen(cfg.port, () => console.log(`[service] listening on :${cfg.port}`));

  // No separate recovery step: crashed work is reclaimed when its lease expires (PLAN §5.6),
  // unprocessed inbox events are simply picked up, unsent posts are still 'pending'.
  const worker = startWorker({
    db: workerDb,
    cfg,
    agent: httpAgentClient(cfg.agentUrl, cfg.agentTimeoutMs),
    records: httpRecordsClient(cfg.recordsUrl, cfg.recordsTimeoutMs),
    chat: httpChatClient(cfg.chatUrl, cfg.chatPostTimeoutMs),
  });

  // Graceful stop is a convenience only; correctness never depends on it (rule 6 — SIGKILL is tested).
  let stopping = false;
  const shutdown = (): void => {
    if (stopping) return;
    stopping = true;
    console.log('[service] shutting down');
    server.close();
    void worker
      .stop()
      .then(() => Promise.all([ingestDb.end(), workerDb.end()]))
      .finally(() => process.exit(0));
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('[service] failed to start', err);
  process.exit(1);
});
