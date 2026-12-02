import { createApp } from './app.js';
import { loadConfig } from './config.js';
import { createPool, migrate } from './db/index.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const db = createPool(config.databaseUrl, config.pgPoolSize);
  await migrate(db);

  const app = createApp({ db });
  const server = app.listen(config.port, () => {
    console.log(`[service] listening on :${config.port}`);
  });

  // Worker loop is started here in a later step (PLAN §2).

  // Graceful stop is a convenience only; correctness never depends on it (rule 6 — SIGKILL is tested).
  const shutdown = (): void => {
    console.log('[service] shutting down');
    server.close(() => void db.end().then(() => process.exit(0)));
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('[service] failed to start', err);
  process.exit(1);
});
