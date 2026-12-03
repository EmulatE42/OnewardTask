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
  /** Parallel loops per kind of work. Events of one thread are still serialized (advisory lock). */
  inboxConcurrency: number;
  agentConcurrency: number;
  writeConcurrency: number;
  outboxConcurrency: number;
  /** Idle sleep of a worker loop when there is nothing to do. */
  pollMs: number;
  leaseMs: number;
  heartbeatMs: number;
  /** How often a streaming agent run checks whether it was cancelled. */
  cancelPollMs: number;
  agentTimeoutMs: number;
  chatPostTimeoutMs: number;
  recordsTimeoutMs: number;
  maxEventAttempts: number;
  maxWriteAttempts: number;
  maxPostAttempts: number;
  /** Pool for workers. */
  pgPoolSize: number;
  /** Separate pool used only by POST /events, so workers can never starve ingest (rule 5). */
  ingestPoolSize: number;
}

export function loadConfig(): Config {
  const leaseMs = int('LEASE_MS', 30_000);
  const cfg: Config = {
    databaseUrl: str('DATABASE_URL', 'postgres://oneward:oneward@localhost:5433/oneward'),
    port: int('PORT', 3000),
    chatUrl: str('CHAT_URL', 'http://localhost:4001'),
    agentUrl: str('AGENT_URL', 'http://localhost:4002'),
    recordsUrl: str('RECORDS_URL', 'http://localhost:4003'),
    inboxConcurrency: int('INBOX_CONCURRENCY', 2),
    agentConcurrency: int('AGENT_CONCURRENCY', 4),
    writeConcurrency: int('WRITE_CONCURRENCY', 2),
    outboxConcurrency: int('OUTBOX_CONCURRENCY', 2),
    pollMs: int('POLL_MS', 100),
    leaseMs,
    heartbeatMs: int('HEARTBEAT_MS', Math.floor(leaseMs / 3)),
    cancelPollMs: int('CANCEL_POLL_MS', 500),
    agentTimeoutMs: int('AGENT_TIMEOUT_MS', 60_000),
    chatPostTimeoutMs: int('CHAT_POST_TIMEOUT_MS', 2_000),
    recordsTimeoutMs: int('RECORDS_TIMEOUT_MS', 5_000),
    maxEventAttempts: int('MAX_EVENT_ATTEMPTS', 5),
    maxWriteAttempts: int('MAX_WRITE_ATTEMPTS', 10),
    maxPostAttempts: int('MAX_POST_ATTEMPTS', 10),
    pgPoolSize: int('PG_POOL_SIZE', 10),
    ingestPoolSize: int('INGEST_POOL_SIZE', 4),
  };
  validateConfig(cfg);
  return cfg;
}

export function validateConfig(cfg: Config): void {
  // Self-fencing stops an agent run at 80% of the lease without a successful renewal; with
  // heartbeat < 40% of the lease, at least two heartbeats get a chance before that.
  if (cfg.heartbeatMs >= cfg.leaseMs * 0.4) {
    throw new Error(`HEARTBEAT_MS (${cfg.heartbeatMs}) must be below 40% of LEASE_MS (${cfg.leaseMs})`);
  }
  if (cfg.cancelPollMs >= cfg.leaseMs * 0.2) {
    throw new Error(`CANCEL_POLL_MS (${cfg.cancelPollMs}) must be below 20% of LEASE_MS (${cfg.leaseMs})`);
  }
  // A write attempt (PUT + read-back GET) runs without a heartbeat, so it must fit in the lease.
  // Overrunning would still be safe (If-Match), but could run two attempts in parallel.
  if (cfg.leaseMs <= 2 * cfg.recordsTimeoutMs) {
    throw new Error(`LEASE_MS (${cfg.leaseMs}) must exceed 2 × RECORDS_TIMEOUT_MS (${cfg.recordsTimeoutMs})`);
  }
  // Loops that can hold a connection at the same time: inbox (one tx each), outbox (holds a
  // connection during the chat call, see handlers/outbox.ts), write + agent loops (short txs + heartbeats).
  const minPool = cfg.inboxConcurrency + cfg.outboxConcurrency + cfg.writeConcurrency + 1;
  if (cfg.pgPoolSize < minPool) {
    throw new Error(`PG_POOL_SIZE (${cfg.pgPoolSize}) must be at least ${minPool} for the configured concurrency`);
  }
  if (cfg.ingestPoolSize < 1) throw new Error('INGEST_POOL_SIZE must be at least 1');
}
