function int(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) throw new Error(`Env ${name} must be a non-negative integer, got "${raw}"`);
  return n;
}

function str(name: string, fallback: string): string {
  return process.env[name] || fallback;
}

export interface Config {
  databaseUrl: string;
  port: number;
  chatUrl: string;
  agentUrl: string;
  recordsUrl: string;
  workerConcurrency: number;
  leaseMs: number;
  heartbeatMs: number;
  chatPostTimeoutMs: number;
  recordsTimeoutMs: number;
  maxEventAttempts: number;
  pgPoolSize: number;
}

export function loadConfig(): Config {
  const leaseMs = int('LEASE_MS', 30_000);
  const cfg: Config = {
    databaseUrl: str('DATABASE_URL', 'postgres://oneward:oneward@localhost:5433/oneward'),
    port: int('PORT', 3000),
    chatUrl: str('CHAT_URL', 'http://localhost:4001'),
    agentUrl: str('AGENT_URL', 'http://localhost:4002'),
    recordsUrl: str('RECORDS_URL', 'http://localhost:4003'),
    workerConcurrency: int('WORKER_CONCURRENCY', 4),
    leaseMs,
    heartbeatMs: int('HEARTBEAT_MS', Math.floor(leaseMs / 3)),
    chatPostTimeoutMs: int('CHAT_POST_TIMEOUT_MS', 2_000),
    recordsTimeoutMs: int('RECORDS_TIMEOUT_MS', 5_000),
    maxEventAttempts: int('MAX_EVENT_ATTEMPTS', 5),
    pgPoolSize: int('PG_POOL_SIZE', 10),
  };

  // PLAN §5.5: ingest must always get a connection (rule 5), so workers
  // (inbox + jobs + outbox dispatcher) must not be able to exhaust the pool.
  if (cfg.pgPoolSize <= cfg.workerConcurrency * 2) {
    throw new Error(
      `PG_POOL_SIZE (${cfg.pgPoolSize}) must exceed 2 × WORKER_CONCURRENCY (${cfg.workerConcurrency}) ` +
        'so the ingest endpoint always gets a connection',
    );
  }
  if (cfg.heartbeatMs >= cfg.leaseMs) {
    throw new Error(`HEARTBEAT_MS (${cfg.heartbeatMs}) must be smaller than LEASE_MS (${cfg.leaseMs})`);
  }
  return cfg;
}
