import { setTimeout as sleep } from 'node:timers/promises';
import { createFakeAgent, type AgentOptions, type FakeAgent } from '../fakes/agent.js';
import { createChatSender, createFakeChat, type ChatEventOut, type ChatSender, type FakeChat, type ReceivedPost } from '../fakes/chat.js';
import { checkInvariants, type InvariantReport } from '../fakes/invariants.js';
import { createFakeRecords, type FakeRecords, type RecordsChaos } from '../fakes/records.js';
import { listen, seededRng, type Listening } from '../fakes/util.js';
import { createApp } from '../src/app.js';
import { httpAgentClient, httpChatClient, httpRecordsClient } from '../src/clients.js';
import type { Config } from '../src/config.js';
import { createPool, migrate, type Db } from '../src/db/index.js';
import type { TestHooks } from '../src/deps.js';
import { startWorker, type Worker } from '../src/worker.js';
import { testConfig, waitFor } from './helpers.js';

/**
 * The service (in-process, real HTTP) wired to the real fakes (HTTP servers on random ports).
 * Events go in through the fake chat sender — at-least-once, 3 s ack timeout, like the platform.
 */
export interface System {
  db: Db;
  cfg: Config;
  chat: FakeChat;
  agent: FakeAgent;
  records: FakeRecords;
  sender: ChatSender;
  hooks: TestHooks;
  serviceUrl: string;
  thread(name?: string): string;
  message(thread: string, text?: string): ChatEventOut;
  cancel(thread: string, requestEventId: string): ChatEventOut;
  approve(thread: string, proposalId: string): ChatEventOut;
  reject(thread: string, proposalId: string): ChatEventOut;
  send(e: ChatEventOut): Promise<unknown>;
  post(thread: string, pred: (p: ReceivedPost) => boolean, what?: string, timeoutMs?: number): Promise<ReceivedPost>;
  proposal(thread: string): Promise<string>;
  kinds(thread: string): string[];
  /** Wait until the service is idle (inbox drained, no pending/running jobs) and the chat sender too. */
  idle(timeoutMs?: number): Promise<void>;
  invariants(): InvariantReport;
  close(): Promise<void>;
}

export async function startSystem(
  opts: {
    agent?: Partial<AgentOptions>;
    records?: Partial<RecordsChaos>;
    cfg?: Partial<Config>;
    duplicateRate?: number;
    seed?: number;
  } = {},
): Promise<System> {
  const seed = opts.seed ?? 42;
  const db = createPool(process.env.DATABASE_URL!, { max: 30 });
  await migrate(db);
  await db.query('TRUNCATE inbox_events, runs, proposals, writes, jobs CASCADE');

  const records = createFakeRecords({ seed, chaos: opts.records ?? {} });
  const recordsSrv = await listen(records.app);
  const agent = createFakeAgent({ recordsUrl: recordsSrv.url, minMs: 200, maxMs: 400, chunkMs: 50, seed, ...opts.agent });
  const agentSrv = await listen(agent.app);
  const chat = createFakeChat({ seed });
  const chatSrv = await listen(chat.app);

  const cfg = testConfig({ ...opts.cfg });
  const hooks: TestHooks = {};
  const ingestDb = createPool(process.env.DATABASE_URL!, { max: 4, connectionTimeoutMillis: 1_000, statementTimeoutMs: 1_500 });
  const serviceSrv: Listening = await listen(createApp({ db: ingestDb }));
  let worker: Worker | undefined = startWorker({
    db,
    cfg,
    agent: httpAgentClient(agentSrv.url, cfg.agentTimeoutMs),
    records: httpRecordsClient(recordsSrv.url, cfg.recordsTimeoutMs),
    chat: httpChatClient(chatSrv.url, cfg.chatPostTimeoutMs),
    hooks,
  });

  const sender = createChatSender({ serviceUrl: serviceSrv.url, rng: seededRng(seed), duplicateRate: opts.duplicateRate ?? 0, maxDuplicateDelayMs: 300 });
  let n = 0;
  const ev = (e: Omit<ChatEventOut, 'event_id'>): ChatEventOut => ({ event_id: `e${++n}-${Date.now()}`, ...e });

  const sys: System = {
    db,
    cfg,
    chat,
    agent,
    records,
    sender,
    hooks,
    serviceUrl: serviceSrv.url,
    thread: (name = 't') => `${name}-${++n}-${Date.now()}`,
    message: (t, text = "move Priya's start date to 3 March") => ev({ type: 'message', thread_id: t, user_id: 'alice', text }),
    cancel: (t, req) => ev({ type: 'cancel', thread_id: t, user_id: 'alice', target_id: req }),
    approve: (t, id) => ev({ type: 'approve', thread_id: t, user_id: 'bob', target_id: id }),
    reject: (t, id) => ev({ type: 'reject', thread_id: t, user_id: 'bob', target_id: id }),
    send: (e) => sender.send(e),
    post: (t, pred, what = 'post', timeoutMs = 5_000) =>
      waitFor(() => chat.inThread(t).find(pred), { timeoutMs, message: `${what} in ${t}` }),
    async proposal(t) {
      return (await sys.post(t, (p) => p.kind === 'proposal', 'proposal')).proposal!.id;
    },
    kinds: (t) => chat.inThread(t).map((p) => p.kind),
    async idle(timeoutMs = 8_000) {
      await sender.drain();
      await waitFor(
        async () => {
          const { rows } = await db.query<{ busy: string }>(
            `SELECT (SELECT count(*) FROM inbox_events WHERE processed_at IS NULL AND dead_at IS NULL)
                  + (SELECT count(*) FROM jobs WHERE status IN ('pending','running')) AS busy`,
          );
          return Number(rows[0]!.busy) === 0 && agent.activeTotal() === 0;
        },
        { timeoutMs, message: 'system idle' },
      );
      await sleep(20);
    },
    invariants: () =>
      checkInvariants({
        sent: sender.all(),
        posts: chat.posts,
        writes: records.log,
        agentCalls: agent.calls,
        agentViolations: agent.violations,
        inFlightSlackMs: cfg.chatPostTimeoutMs,
      }),
    async close() {
      sender.stop();
      await worker?.stop();
      worker = undefined;
      await Promise.all([serviceSrv.close(), chatSrv.close(), agentSrv.close(), recordsSrv.close()]);
      await Promise.all([db.end(), ingestDb.end()]);
    },
  };
  return sys;
}
