import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { createFakeAgent } from './agent.js';
import { createChatSender, createFakeChat, type ChatEventOut, type ReceivedPost } from './chat.js';
import { checkInvariants } from './invariants.js';
import { createFakeRecords } from './records.js';
import { requestText, scenarios, type Scenario, type World } from './scenarios.js';
import { listen, seededRng } from './util.js';

/**
 * npm run fakes [-- --scenario=<name|all> --seed=<n> --fast --serve]
 *
 * Starts Fake Chat (:4001), Fake Agent (:4002) and Fake Records (:4003) — the ports the service
 * uses by default — then drives scenarios against the running service (`npm start`) and checks
 * rules 1–5 from what the fakes observed. --serve only starts the fakes (for manual testing).
 */

const { values: args } = parseArgs({
  options: {
    scenario: { type: 'string', default: 'all' },
    seed: { type: 'string', default: '1' },
    fast: { type: 'boolean', default: false },
    serve: { type: 'boolean', default: false },
    service: { type: 'string', default: process.env.SERVICE_URL ?? 'http://localhost:3000' },
    list: { type: 'boolean', default: false },
  },
});

if (args.list) {
  for (const s of scenarios) console.log(`${s.name.padEnd(24)} ${s.description}`);
  process.exit(0);
}

const seed = Number(args.seed);
const rng = seededRng(seed);
const port = (name: string, d: number): number => Number(process.env[name] ?? d);

const records = createFakeRecords({ seed });
const recordsSrv = await listen(records.app, port('RECORDS_PORT', 4003));
const agent = createFakeAgent({
  recordsUrl: recordsSrv.url,
  seed,
  ...(args.fast ? { minMs: 300, maxMs: 1_500, chunkMs: 100 } : {}), // default: the brief's 5–30 s
});
const agentSrv = await listen(agent.app, port('AGENT_PORT', 4002));
const chat = createFakeChat({ seed });
const chatSrv = await listen(chat.app, port('CHAT_PORT', 4001));

console.log(`[fakes] chat ${chatSrv.url} · agent ${agentSrv.url} (${agent.opts.minMs}–${agent.opts.maxMs} ms) · records ${recordsSrv.url}`);

if (args.serve) {
  console.log('[fakes] serving only (Ctrl+C to stop)');
} else {
  const ok = await fetch(`${args.service}/health`).then((r) => r.ok).catch(() => false);
  if (!ok) {
    console.error(`[fakes] service not reachable at ${args.service} — start it first with \`npm start\``);
    process.exit(1);
  }
  const selected = args.scenario === 'all' ? scenarios : scenarios.filter((s) => s.name === args.scenario);
  if (selected.length === 0) {
    console.error(`[fakes] unknown scenario "${args.scenario}" (try --list)`);
    process.exit(1);
  }

  let failed = 0;
  for (const s of selected) failed += (await runScenario(s)) ? 0 : 1;
  console.log(failed === 0 ? '\nALL PASS' : `\n${failed} scenario(s) FAILED`);
  await Promise.all([chatSrv.close(), agentSrv.close(), recordsSrv.close()]);
  process.exit(failed === 0 ? 0 : 1);
}

async function runScenario(s: Scenario): Promise<boolean> {
  const prefix = `${s.name}-${seed}-${Date.now().toString(36)}`;
  console.log(`\n▶ ${s.name} — ${s.description}`);

  Object.assign(records.chaos, {
    timeoutAfterApplyRate: 0,
    timeoutBeforeApplyRate: 0,
    minLatencyMs: 0,
    maxLatencyMs: 0,
    idempotencyKeys: true,
    ...s.records,
  });
  Object.assign(agent.opts, { errorRate: 0, cutRate: 0, ...s.agent });
  const from = { posts: chat.posts.length, writes: records.log.length, calls: agent.calls.length, viol: agent.violations.length };
  const sender = createChatSender({ serviceUrl: args.service, rng, duplicateRate: s.duplicateRate ?? 0 });

  let n = 0;
  const ev = (e: Omit<ChatEventOut, 'event_id'>): ChatEventOut => ({ event_id: `${prefix}-e${++n}`, ...e });
  const patienceMs = agent.opts.maxMs * 3 + 60_000;
  const w: World = {
    rng,
    chat,
    records,
    agent,
    sender,
    patienceMs,
    thread: (name) => `${prefix}-${name}`,
    message: (t, person, text) => ev({ type: 'message', thread_id: t, user_id: 'requester', text: text ?? requestText(person, rng) }),
    cancel: (t, req) => ev({ type: 'cancel', thread_id: t, user_id: 'requester', target_id: req }),
    approve: (t, id) => ev({ type: 'approve', thread_id: t, user_id: 'approver', target_id: id }),
    reject: (t, id) => ev({ type: 'reject', thread_id: t, user_id: 'approver', target_id: id }),
    send: (e) => sender.send(e),
    async waitPost(t, pred, what) {
      const deadline = Date.now() + patienceMs;
      for (;;) {
        const p = chat.inThread(t).find(pred);
        if (p) return p;
        if (Date.now() > deadline) throw new Error(`timed out waiting for "${what}" in ${t}`);
        await sleep(50);
      }
    },
    async waitProposal(t, replyTo) {
      const p = await w.waitPost(t, (x: ReceivedPost) => x.kind === 'proposal' && (!replyTo || x.reply_to === replyTo), 'proposal');
      return p.proposal!.id;
    },
  };

  const t0 = Date.now();
  let error: unknown;
  try {
    await s.run(w);
  } catch (err) {
    error = err;
  }
  await sender.drain();
  await waitQuiet(s.quietMs ?? 4_000);
  sender.stop();

  const report = checkInvariants({
    sent: sender.all(),
    posts: chat.posts.slice(from.posts),
    writes: records.log.slice(from.writes),
    agentCalls: agent.calls.slice(from.calls),
    agentViolations: agent.violations.slice(from.viol),
    inFlightSlackMs: 3_000,
  });
  const pass = report.ok && !error;
  console.log(`  ${Object.entries(report.stats).map(([k, v]) => `${k}=${v}`).join(' ')}  (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
  if (error) console.log(`  scenario error: ${error instanceof Error ? error.message : String(error)}`);
  for (const v of report.violations) console.log(`  ✗ ${v}`);
  console.log(pass ? '  PASS' : '  FAIL');
  return pass;
}

/** Wait until nothing happened for `quietMs`: no new posts or writes, no agent stream running. */
async function waitQuiet(quietMs: number): Promise<void> {
  let last = `${chat.posts.length}/${records.log.length}`;
  let since = Date.now();
  while (Date.now() - since < quietMs) {
    await sleep(200);
    const now = `${chat.posts.length}/${records.log.length}`;
    if (now !== last || agent.activeTotal() > 0) {
      last = now;
      since = Date.now();
    }
  }
}
