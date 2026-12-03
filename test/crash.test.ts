import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createFakeAgent, type FakeAgent } from '../fakes/agent.js';
import { createChatSender, createFakeChat, type ChatEventOut, type ChatSender, type FakeChat } from '../fakes/chat.js';
import { checkInvariants } from '../fakes/invariants.js';
import { createFakeRecords, type FakeRecords, type RecordsChaos } from '../fakes/records.js';
import { between, listen, seededRng, shuffle, type Listening, type Rng } from '../fakes/util.js';
import { createPool, migrate, type Db } from '../src/db/index.js';
import { waitFor } from './helpers.js';

/**
 * Rule 6: the service can be killed and restarted at any moment without breaking rules 1–4.
 *
 * The service runs as a real child process and is stopped with SIGKILL (no shutdown hooks run).
 * The fakes live in the test process, so they survive the crash: the chat keeps (re)delivering
 * events while the service is down, the Records API keeps its writes, the chat keeps its posts.
 * Kills are both targeted at the worst moments and random under load. Afterwards rules 1–4 are
 * checked from the fakes' observations, and the service must have fully recovered.
 *
 * Rule 5 is not checked here: while the process is dead nothing can be acked (the chat redelivers).
 */

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const LEASE_MS = 1_500;

async function freePort(): Promise<number> {
  const srv = createServer();
  srv.listen(0, '127.0.0.1');
  await once(srv, 'listening');
  const { port } = srv.address() as { port: number };
  await new Promise((r) => srv.close(r));
  return port;
}

class ServiceProcess {
  private proc: ChildProcess | undefined;
  readonly logs: string[] = [];
  kills = 0;
  readonly killTimes: number[] = [];
  constructor(
    readonly url: string,
    private readonly env: Record<string, string>,
  ) {}

  get running(): boolean {
    return this.proc !== undefined;
  }

  async start(): Promise<void> {
    const proc = spawn(process.execPath, ['--import', 'tsx', 'src/server.ts'], {
      cwd: ROOT,
      env: { ...process.env, ...this.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const log = (b: Buffer): void => {
      this.logs.push(b.toString());
    };
    proc.stdout!.on('data', log);
    proc.stderr!.on('data', log);
    this.proc = proc;
    await waitFor(
      async () => {
        if (proc.exitCode !== null) throw new Error(`service exited on start:\n${this.logs.join('')}`);
        return fetch(`${this.url}/health`).then((r) => r.ok).catch(() => false);
      },
      { timeoutMs: 20_000, intervalMs: 50, message: 'service up' },
    );
  }

  /** SIGKILL — no graceful shutdown, in-flight work is simply gone. */
  async kill(): Promise<void> {
    const proc = this.proc;
    if (!proc) return;
    this.proc = undefined;
    this.kills++;
    this.killTimes.push(Date.now());
    if (proc.exitCode === null) {
      proc.kill('SIGKILL');
      await once(proc, 'exit');
    }
  }
}

interface Rig {
  db: Db;
  svc: ServiceProcess;
  chat: FakeChat;
  agent: FakeAgent;
  records: FakeRecords;
  sender: ChatSender;
  rng: Rng;
  ev(e: Omit<ChatEventOut, 'event_id'>): ChatEventOut;
  thread(): string;
  /** Wait until the service has fully settled: nothing in flight, inbox drained, no open jobs. */
  settled(quietMs?: number): Promise<void>;
  /** Rules 1–4 from the fakes' observations (R5 excluded, see file comment). */
  violations(): string[];
  close(): Promise<void>;
}

async function startRig(opts: { records?: Partial<RecordsChaos>; agentMs?: [number, number]; duplicateRate?: number; seed?: number } = {}): Promise<Rig> {
  const seed = opts.seed ?? 11;
  const rng = seededRng(seed);
  const db = createPool(process.env.DATABASE_URL!, { max: 4 });
  await migrate(db); // a brand-new database has no tables until someone migrates (this file runs first)
  await db.query('TRUNCATE inbox_events, runs, proposals, writes, jobs CASCADE');

  const records = createFakeRecords({ seed, chaos: opts.records ?? {} });
  const recordsSrv = await listen(records.app);
  const [minMs, maxMs] = opts.agentMs ?? [300, 800];
  const agent = createFakeAgent({ recordsUrl: recordsSrv.url, minMs, maxMs, chunkMs: 50, seed });
  const agentSrv = await listen(agent.app);
  const chat = createFakeChat({ seed });
  const chatSrv = await listen(chat.app);
  const servers: Listening[] = [recordsSrv, agentSrv, chatSrv];

  const port = await freePort();
  const svc = new ServiceProcess(`http://127.0.0.1:${port}`, {
    DATABASE_URL: process.env.DATABASE_URL!,
    PORT: String(port),
    CHAT_URL: chatSrv.url,
    AGENT_URL: agentSrv.url,
    RECORDS_URL: recordsSrv.url,
    LEASE_MS: String(LEASE_MS),
    HEARTBEAT_MS: '400',
    CANCEL_POLL_MS: '100',
    POLL_MS: '20',
    RECORDS_TIMEOUT_MS: '500',
    CHAT_POST_TIMEOUT_MS: '1000',
    AGENT_TIMEOUT_MS: '10000',
  });
  await svc.start();

  const sender = createChatSender({ serviceUrl: svc.url, rng, duplicateRate: opts.duplicateRate ?? 0, retryDelayMs: 100 });
  let n = 0;
  const rig: Rig = {
    db,
    svc,
    chat,
    agent,
    records,
    sender,
    rng,
    ev: (e) => ({ event_id: `crash-e${++n}-${seed}-${Date.now()}`, ...e }),
    thread: () => `crash-t${++n}-${Date.now()}`,
    async settled(quietMs = LEASE_MS * 2 + 1_000) {
      await sender.drain();
      let last = '';
      let since = Date.now();
      await waitFor(
        async () => {
          const { rows } = await db.query<{ open: string }>(
            `SELECT (SELECT count(*) FROM inbox_events WHERE processed_at IS NULL AND dead_at IS NULL)
                  + (SELECT count(*) FROM jobs WHERE status IN ('pending','running')) AS open`,
          );
          const now = `${chat.posts.length}/${records.log.length}/${rows[0]!.open}/${agent.activeTotal()}`;
          if (now !== last) {
            last = now;
            since = Date.now();
          }
          return Number(rows[0]!.open) === 0 && agent.activeTotal() === 0 && Date.now() - since >= quietMs;
        },
        { timeoutMs: 60_000, intervalMs: 100, message: 'service settled after crashes' },
      );
    },
    violations: () =>
      checkInvariants({
        sent: sender.all(),
        posts: chat.posts,
        writes: records.log,
        agentCalls: agent.calls,
        agentViolations: agent.violations,
        inFlightSlackMs: 1_000,
      }).violations.filter((v) => !v.startsWith('R5')),
    async close() {
      sender.stop();
      await svc.kill();
      await Promise.all(servers.map((s) => s.close()));
      await db.end();
    },
  };
  return rig;
}

const msgText = (person: string): string => `move ${person}'s start date to 3 March`;

let rig: Rig;
let failed = false;
beforeEach(() => {
  failed = false;
});
afterEach(async (ctx) => {
  if ((rig as Rig | undefined) === undefined) return; // startRig itself failed — its error is reported
  failed = ctx.task.result?.state === 'fail';
  if (failed) {
    console.log(`--- service logs (${rig.svc.kills} kills) ---\n${rig.svc.logs.join('').slice(-6_000)}`);
    console.log('--- chat posts ---\n' + rig.chat.posts.map((p) => `${p.thread_id} ${p.kind} ${p.reply_to}`).join('\n'));
    console.log('--- agent calls ---\n' + rig.agent.calls.map((c) => `${c.thread_id} run=${c.run_id.slice(0, 8)} started=${c.started % 100000} ended=${c.ended === undefined ? '-' : c.ended % 100000} ${c.outcome}`).join('\n'));
    console.log(`--- kills at ---\n${rig.svc.killTimes.map((t) => t % 100000).join(' ')}`);
  }
  await rig.close();
  rig = undefined as unknown as Rig;
});

describe('rule 6 — targeted kills at the worst moments', { timeout: 120_000 }, () => {
  it('killed while the agent is streaming → after restart the run is failed, the thread is free again', async () => {
    rig = await startRig({ agentMs: [3_000, 3_000] });
    const t = rig.thread();
    await rig.sender.send(rig.ev({ type: 'message', thread_id: t, user_id: 'u', text: msgText('Priya') }));
    await waitFor(() => rig.agent.activeTotal() === 1, { message: 'agent streaming' });

    await rig.svc.kill();
    await rig.svc.start();

    await waitFor(() => rig.chat.inThread(t).find((p) => p.kind === 'run_failed'), { timeoutMs: 10_000, message: 'run_failed' });
    expect(rig.agent.calls[0]!.outcome).toBe('aborted'); // the stream died with the process
    rig.agent.opts.minMs = rig.agent.opts.maxMs = 300;
    await rig.sender.send(rig.ev({ type: 'message', thread_id: t, user_id: 'u', text: msgText('Priya') }));
    await waitFor(() => rig.chat.inThread(t).find((p) => p.kind === 'proposal'), { timeoutMs: 10_000, message: 'new proposal' });
    await rig.settled();
    expect(rig.violations()).toEqual([]);
  });

  it('killed after the Records API applied the write but before the answer arrived → still exactly one write', async () => {
    // Idempotency keys off: only If-Match + read-back protect against the second write.
    rig = await startRig({ records: { idempotencyKeys: false } });
    let crashed: Promise<void> | undefined;
    rig.records.hooks.afterApply = () => {
      if (crashed) return false;
      crashed = rig.svc.kill(); // the process dies while waiting for this response
      return true;
    };
    const t = rig.thread();
    await rig.sender.send(rig.ev({ type: 'message', thread_id: t, user_id: 'u', text: msgText('Priya') }));
    const p = await waitFor(() => rig.chat.inThread(t).find((x) => x.kind === 'proposal'), { timeoutMs: 10_000 });
    await rig.sender.send(rig.ev({ type: 'approve', thread_id: t, user_id: 'v', target_id: p.proposal!.id }));

    await waitFor(() => crashed !== undefined, { timeoutMs: 10_000, message: 'crash during write' });
    await crashed;
    await rig.svc.start();

    await waitFor(() => rig.chat.inThread(t).find((x) => x.kind.startsWith('write_')), { timeoutMs: 15_000, message: 'write outcome' });
    await rig.settled();
    expect(rig.records.log).toHaveLength(1);
    expect(rig.chat.inThread(t).find((x) => x.kind.startsWith('write_'))!.kind).toBe('write_applied');
    expect(rig.violations()).toEqual([]);
  });

  it('killed after the chat stored the proposal post but before acking it → re-sent once, deduped, still approvable', async () => {
    rig = await startRig();
    let crashed: Promise<void> | undefined;
    rig.chat.hooks.afterStore = (post) => {
      if (crashed || post.kind !== 'proposal') return false;
      crashed = rig.svc.kill();
      return true;
    };
    const t = rig.thread();
    await rig.sender.send(rig.ev({ type: 'message', thread_id: t, user_id: 'u', text: msgText('Alex') }));
    await waitFor(() => crashed !== undefined, { timeoutMs: 10_000, message: 'crash during post' });
    await crashed;
    await rig.svc.start();

    await waitFor(() => rig.chat.duplicatesDropped > 0, { timeoutMs: 10_000, message: 'post re-sent after restart' });
    const proposals = rig.chat.inThread(t).filter((x) => x.kind === 'proposal');
    expect(proposals).toHaveLength(1);
    await rig.sender.send(rig.ev({ type: 'approve', thread_id: t, user_id: 'v', target_id: proposals[0]!.proposal!.id }));
    await waitFor(() => rig.chat.inThread(t).find((x) => x.kind === 'write_applied'), { timeoutMs: 10_000 });
    await rig.settled();
    expect(rig.records.log).toHaveLength(1);
    expect(rig.violations()).toEqual([]);
  });

  it('killed right after acking an approve and a cancel → both are applied after restart, nothing lost', async () => {
    rig = await startRig();
    const [t1, t2] = [rig.thread(), rig.thread()];
    const m2 = rig.ev({ type: 'message', thread_id: t2, user_id: 'u', text: msgText('Maria') });
    await rig.sender.send(rig.ev({ type: 'message', thread_id: t1, user_id: 'u', text: msgText('Sam') }));
    await rig.sender.send(m2);
    const p1 = await waitFor(() => rig.chat.inThread(t1).find((x) => x.kind === 'proposal'), { timeoutMs: 10_000 });
    const p2 = await waitFor(() => rig.chat.inThread(t2).find((x) => x.kind === 'proposal'), { timeoutMs: 10_000 });

    await rig.sender.send(rig.ev({ type: 'approve', thread_id: t1, user_id: 'v', target_id: p1.proposal!.id }));
    await rig.sender.send(rig.ev({ type: 'cancel', thread_id: t2, user_id: 'u', target_id: m2.event_id }));
    await rig.svc.kill(); // acked = durably stored, even if not processed yet
    // Sent while the service is down: the chat keeps redelivering until it is acked after restart.
    const late = rig.sender.send(rig.ev({ type: 'approve', thread_id: t2, user_id: 'v', target_id: p2.proposal!.id }));
    await sleep(300);
    await rig.svc.start();
    await late;

    await rig.settled();
    expect(rig.records.log.map((w) => w.reference)).toEqual([p1.proposal!.id]);
    expect(rig.chat.inThread(t2).map((x) => x.kind)).toContain('cancelled');
    expect(rig.violations()).toEqual([]);
  });
});

describe('rule 6 — random kills under load', { timeout: 240_000 }, () => {
  it('8 random SIGKILLs while 10 threads run requests, approvals, cancels, duplicates and flaky writes', async () => {
    rig = await startRig({ records: { timeoutAfterApplyRate: 0.3, timeoutBeforeApplyRate: 0.1 }, duplicateRate: 0.3, seed: Number(process.env.CRASH_SEED ?? 23) });
    const { rng } = rig;
    const people = ['Priya', 'Alex', 'Sam', 'Maria', 'Li', 'Omar', 'Noor', 'Jonas'];
    const threads = Array.from({ length: 10 }, () => rig.thread());

    // Humans react to every proposal: mostly approve (sometimes twice), sometimes cancel+approve, reject, or nothing.
    const decided = new Set<string>();
    const decisions: Promise<unknown>[] = [];
    rig.chat.onPost((p) => {
      if (p.kind !== 'proposal' || !p.proposal || decided.has(p.proposal.id)) return;
      decided.add(p.proposal.id);
      const id = p.proposal.id;
      const roll = rng();
      const approve = (): ChatEventOut => rig.ev({ type: 'approve', thread_id: p.thread_id, user_id: 'v', target_id: id });
      decisions.push(
        sleep(between(rng, 0, 400)).then((): Promise<unknown> | null => {
          if (roll < 0.6) return Promise.all([rig.sender.send(approve()), rng() < 0.4 ? rig.sender.send(approve()) : null]);
          if (roll < 0.75) {
            const cancel = rig.ev({ type: 'cancel', thread_id: p.thread_id, user_id: 'u', target_id: p.reply_to });
            return Promise.all(shuffle(rng, [cancel, approve()]).map((e) => rig.sender.send(e)));
          }
          if (roll < 0.9) return rig.sender.send(rig.ev({ type: 'reject', thread_id: p.thread_id, user_id: 'v', target_id: id }));
          return null;
        }),
      );
    });

    // Load: each thread sends 2–3 requests over ~6 s (bursts → busy replies), some cancelled mid-run.
    const load = Promise.all(
      threads.map(async (t) => {
        for (let i = 0; i < 2 + Math.floor(rng() * 2); i++) {
          await sleep(between(rng, 0, 2_500));
          const m = rig.ev({ type: 'message', thread_id: t, user_id: 'u', text: msgText(people[Math.floor(rng() * people.length)]!) });
          await rig.sender.send(m);
          if (rng() < 0.2) {
            await sleep(between(rng, 50, 500));
            await rig.sender.send(rig.ev({ type: 'cancel', thread_id: t, user_id: 'u', target_id: m.event_id }));
          }
        }
      }),
    );

    // Chaos monkey: 8 SIGKILLs at random moments, restarting after a random pause.
    for (let i = 0; i < 8; i++) {
      await sleep(between(rng, 300, 1_500));
      await rig.svc.kill();
      await sleep(between(rng, 0, 600));
      await rig.svc.start();
    }
    await load;
    await Promise.all(decisions);
    await rig.settled();

    // Rules 1–4 held across all crashes.
    const viol = rig.violations();
    if (viol.length > 0 && process.env.CRASH_DEBUG) {
      for (const v of viol) {
        const id = /message (\S+)/.exec(v)?.[1];
        if (!id) continue;
        const { rows: inbox } = await rig.db.query(`SELECT event_id, type, thread_id, target_id, received_at, processed_at, attempts, last_error FROM inbox_events WHERE event_id = $1 OR target_id = $1`, [id]);
        const { rows: runs } = await rig.db.query(`SELECT id, status, created_at, updated_at FROM runs WHERE request_event_id = $1`, [id]);
        const { rows: jobs } = await rig.db.query(`SELECT id, kind, status, attempts, payload->>'kind' AS post, last_error FROM jobs WHERE run_id = ANY($1::uuid[]) OR payload->>'reply_to' = $2`, [runs.map((r) => r.id), id]);
        console.log(JSON.stringify({ v, inbox, runs, jobs, sent: rig.sender.all().find((x) => x.event.event_id === id), killTimes: rig.svc.killTimes }, null, 1));
      }
    }
    expect(viol).toEqual([]);

    // And the service fully recovered: every approved, uncancelled, unrejected proposal got a write outcome.
    const sent = rig.sender.all().map((s) => s.event);
    for (const p of rig.chat.posts.filter((x) => x.kind === 'proposal')) {
      const id = p.proposal!.id;
      const approved = sent.some((e) => e.type === 'approve' && e.target_id === id);
      const cancelled = sent.some((e) => e.type === 'cancel' && e.target_id === p.reply_to);
      const rejected = sent.some((e) => e.type === 'reject' && e.target_id === id);
      if (approved && !cancelled && !rejected) {
        expect(rig.chat.inThread(p.thread_id).some((x) => x.reply_to === p.reply_to && x.kind.startsWith('write_'))).toBe(true);
      }
    }
    const { rows } = await rig.db.query(`SELECT count(*)::int AS n FROM inbox_events WHERE dead_at IS NOT NULL`);
    expect(rows[0].n).toBe(0);
    console.log(
      `[crash] kills=${rig.svc.kills} events=${sent.length} agentRuns=${rig.agent.calls.length} ` +
        `proposals=${rig.chat.posts.filter((x) => x.kind === 'proposal').length} writes=${rig.records.log.length} ` +
        `duplicatePostsDropped=${rig.chat.duplicatesDropped}`,
    );
  });
});
