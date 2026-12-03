import { setTimeout as sleep } from 'node:timers/promises';
import request from 'supertest';
import { createApp } from '../src/app.js';
import type { AgentClient, AgentResult, ChatClient, ChatPost, PutOutcome, RecordsClient, RecordView } from '../src/clients.js';
import { validateConfig, type Config } from '../src/config.js';
import { createPool, migrate, type Db } from '../src/db/index.js';
import type { TestHooks } from '../src/deps.js';
import { startWorker, type Worker } from '../src/worker.js';

export function testConfig(overrides: Partial<Config> = {}): Config {
  const cfg: Config = {
    databaseUrl: process.env.DATABASE_URL!,
    port: 0,
    chatUrl: '',
    agentUrl: '',
    recordsUrl: '',
    inboxConcurrency: 2,
    agentConcurrency: 4,
    writeConcurrency: 2,
    outboxConcurrency: 2,
    pollMs: 10,
    leaseMs: 2_000,
    heartbeatMs: 500,
    cancelPollMs: 20,
    agentTimeoutMs: 10_000,
    chatPostTimeoutMs: 1_000,
    recordsTimeoutMs: 300,
    maxEventAttempts: 3,
    maxWriteAttempts: 10,
    maxPostAttempts: 5,
    pgPoolSize: 20,
    ingestPoolSize: 4,
    ...overrides,
  };
  validateConfig(cfg);
  return cfg;
}

// ---------------------------------------------------------------- in-memory stubs

/** Agent stub: "streams" for `delayMs`, honours abort, returns `result(text)`. */
export class StubAgent implements AgentClient {
  delayMs = 50;
  calls: string[] = [];
  aborted: string[] = [];
  /** Concurrently running agent streams, and the maximum ever observed (rule 3 evidence). */
  active = 0;
  maxActive = 0;
  result: (text: string) => AgentResult = () => ({
    record_id: 'priya',
    change: { start_date: '2027-03-03' },
    expected_version: 1,
  });

  async run(input: { runId: string; threadId: string; text: string }, signal: AbortSignal): Promise<AgentResult> {
    this.calls.push(input.runId);
    this.active++;
    this.maxActive = Math.max(this.maxActive, this.active);
    try {
      await sleep(this.delayMs, undefined, { signal });
    } catch (err) {
      this.aborted.push(input.runId);
      throw err;
    } finally {
      this.active--;
    }
    return this.result(input.text);
  }
}

/** Records stub with version check, optional idempotency keys, and "timeout after apply". */
export class StubRecords implements RecordsClient {
  records = new Map<string, RecordView>([['priya', { id: 'priya', data: { start_date: '2027-02-01' }, version: 1 }]]);
  /** Every write that was actually applied — the primary evidence for rules 1 and 2. */
  log: { recordId: string; key: string; change: Record<string, unknown> }[] = [];
  idempotencyKeys = true;
  /** Next N puts apply the write and then report a timeout. */
  timeoutAfterApply = 0;
  /** Next N puts time out WITHOUT applying. */
  timeoutBeforeApply = 0;
  /** GET fails (records system unreachable for reads). */
  failGets = false;
  private seenKeys = new Map<string, RecordView>();

  async put(
    recordId: string,
    req: { expectedVersion: number; idempotencyKey: string; reference: string; change: Record<string, unknown> },
  ): Promise<PutOutcome> {
    if (this.timeoutBeforeApply > 0) {
      this.timeoutBeforeApply--;
      return { kind: 'unknown', error: 'timeout' };
    }
    const rec = this.records.get(recordId);
    if (!rec) return { kind: 'not_found' };
    if (this.idempotencyKeys) {
      const seen = this.seenKeys.get(req.idempotencyKey);
      if (seen) return { kind: 'ok', record: seen };
    }
    if (rec.version !== req.expectedVersion) return { kind: 'conflict' };
    const next: RecordView = {
      id: recordId,
      data: { ...rec.data, ...req.change },
      version: rec.version + 1,
      ...(this.idempotencyKeys && { last_write_key: req.idempotencyKey }),
    };
    this.records.set(recordId, next);
    this.log.push({ recordId, key: req.idempotencyKey, change: req.change });
    if (this.idempotencyKeys) this.seenKeys.set(req.idempotencyKey, next);
    if (this.timeoutAfterApply > 0) {
      this.timeoutAfterApply--;
      return { kind: 'unknown', error: 'timeout' };
    }
    return { kind: 'ok', record: next };
  }

  async get(recordId: string): Promise<RecordView | null> {
    if (this.failGets) throw new Error('records unavailable');
    return this.records.get(recordId) ?? null;
  }
}

/** Chat stub: stores posts per thread, dedupes on message_id like a real idempotent API. */
export class StubChat implements ChatClient {
  posts: (ChatPost & { thread_id: string })[] = [];
  failNext = 0;

  async post(threadId: string, msg: ChatPost): Promise<void> {
    if (this.failNext > 0) {
      this.failNext--;
      throw new Error('chat unavailable');
    }
    if (this.posts.some((p) => p.message_id === msg.message_id)) return;
    this.posts.push({ ...msg, thread_id: threadId });
  }

  inThread(threadId: string): (ChatPost & { thread_id: string })[] {
    return this.posts.filter((p) => p.thread_id === threadId);
  }
}

// ---------------------------------------------------------------- harness

export interface Harness {
  app: ReturnType<typeof createApp>;
  db: Db;
  agent: StubAgent;
  records: StubRecords;
  chat: StubChat;
  hooks: TestHooks;
  send(event: Record<string, unknown>): Promise<request.Response>;
  startWorker(cfg?: Partial<Config>): void;
  stopWorker(): Promise<void>;
  close(): Promise<void>;
}

let seq = 0;
export const uid = (prefix: string): string => `${prefix}-${Date.now()}-${++seq}`;

export async function createHarness(opts: { worker?: boolean; cfg?: Partial<Config> } = {}): Promise<Harness> {
  const db = createPool(process.env.DATABASE_URL!, { max: 30 });
  await migrate(db);
  await db.query('TRUNCATE inbox_events, runs, proposals, writes, jobs CASCADE');

  const agent = new StubAgent();
  const records = new StubRecords();
  const chat = new StubChat();
  const hooks: TestHooks = {};
  const app = createApp({ db });
  let worker: Worker | undefined;

  const h: Harness = {
    app,
    db,
    agent,
    records,
    chat,
    hooks,
    send: (event) => request(app).post('/events').send(event),
    startWorker(cfg) {
      worker = startWorker({ db, cfg: testConfig({ ...opts.cfg, ...cfg }), agent, records, chat, hooks });
    },
    async stopWorker() {
      await worker?.stop();
      worker = undefined;
    },
    async close() {
      await h.stopWorker();
      await db.end();
    },
  };
  if (opts.worker !== false) h.startWorker();
  return h;
}

export async function waitFor<T>(
  fn: () => T | Promise<T>,
  { timeoutMs = 5_000, intervalMs = 10, message = 'condition' } = {},
): Promise<NonNullable<T>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v as NonNullable<T>;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${message}`);
    await sleep(intervalMs);
  }
}

/** Wait until the inbox is drained and no job is pending/running. */
export async function waitIdle(db: Db, timeoutMs = 5_000): Promise<void> {
  await waitFor(
    async () => {
      const { rows } = await db.query<{ busy: number }>(
        `SELECT (SELECT count(*) FROM inbox_events WHERE processed_at IS NULL AND dead_at IS NULL)
              + (SELECT count(*) FROM jobs WHERE status IN ('pending','running'))::int AS busy`,
      );
      return Number(rows[0]!.busy) === 0;
    },
    { timeoutMs, message: 'service idle' },
  );
}

export const msg = (thread: string, eventId = uid('m'), text = "move Priya's start date to 3 March") => ({
  event_id: eventId,
  type: 'message',
  thread_id: thread,
  user_id: 'alice',
  text,
});
export const approve = (thread: string, proposalId: string, eventId = uid('a')) => ({
  event_id: eventId,
  type: 'approve',
  thread_id: thread,
  user_id: 'bob',
  target_id: proposalId,
});
export const reject = (thread: string, proposalId: string, eventId = uid('r')) => ({
  event_id: eventId,
  type: 'reject',
  thread_id: thread,
  user_id: 'bob',
  target_id: proposalId,
});
export const cancel = (thread: string, requestEventId: string, eventId = uid('c')) => ({
  event_id: eventId,
  type: 'cancel',
  thread_id: thread,
  user_id: 'alice',
  target_id: requestEventId,
});
