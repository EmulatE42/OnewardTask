import { setTimeout as sleep } from 'node:timers/promises';
import type { AgentOptions, FakeAgent } from './agent.js';
import type { ChatEventOut, ChatSender, FakeChat, ReceivedPost } from './chat.js';
import type { FakeRecords, RecordsChaos } from './records.js';
import { between, shuffle, type Rng } from './util.js';

/** What a scenario can use. Thread and event ids are unique per run (the service DB persists). */
export interface World {
  rng: Rng;
  chat: FakeChat;
  records: FakeRecords;
  agent: FakeAgent;
  sender: ChatSender;
  /** Max time to wait for an expected post (scales with agent duration). */
  patienceMs: number;
  thread(name: string): string;
  message(thread: string, person: string, text?: string): ChatEventOut;
  cancel(thread: string, requestEventId: string): ChatEventOut;
  approve(thread: string, proposalId: string): ChatEventOut;
  reject(thread: string, proposalId: string): ChatEventOut;
  send(e: ChatEventOut): Promise<unknown>;
  waitPost(thread: string, pred: (p: ReceivedPost) => boolean, what: string): Promise<ReceivedPost>;
  waitProposal(thread: string, replyTo?: string): Promise<string>;
}

export interface Scenario {
  name: string;
  description: string;
  records?: Partial<RecordsChaos>;
  agent?: Partial<Pick<AgentOptions, 'errorRate' | 'cutRate'>>;
  duplicateRate?: number;
  /** Quiet period (no new posts, nothing in flight) before invariants are checked. */
  quietMs?: number;
  run(w: World): Promise<void>;
}

const DATES = ['3 March', '14 April', '1 May', '20 June', '7 July', '15 August', '2 September'];
export const requestText = (person: string, rng: Rng): string =>
  `move ${person[0]!.toUpperCase()}${person.slice(1)}'s start date to ${DATES[Math.floor(rng() * DATES.length)]}`;

const isWriteOutcome = (p: ReceivedPost): boolean => p.kind.startsWith('write_');

export const scenarios: Scenario[] = [
  {
    name: 'happy',
    description: 'three threads: request → proposal → approve → written',
    async run(w) {
      await Promise.all(
        ['priya', 'alex', 'sam'].map(async (person) => {
          const t = w.thread(person);
          await w.send(w.message(t, person));
          const proposalId = await w.waitProposal(t);
          await sleep(200);
          await w.send(w.approve(t, proposalId));
          await w.waitPost(t, (p) => p.kind === 'write_applied', 'write_applied');
        }),
      );
    },
  },
  {
    name: 'duplicates',
    description: 'every event may be delivered twice; messages sent 3×, approves 5× plus extra approve events',
    duplicateRate: 0.5,
    async run(w) {
      await Promise.all(
        ['maria', 'li', 'omar'].map(async (person) => {
          const t = w.thread(person);
          const m = w.message(t, person);
          await Promise.all([w.send(m), w.send(m), w.send(m)]);
          const proposalId = await w.waitProposal(t);
          const a = w.approve(t, proposalId);
          await Promise.all([...Array.from({ length: 5 }, () => w.send(a)), w.send(w.approve(t, proposalId)), w.send(w.approve(t, proposalId))]);
          await w.waitPost(t, isWriteOutcome, 'write outcome');
        }),
      );
    },
  },
  {
    name: 'busy-thread',
    description: 'bursts of 5 messages into one thread (two threads in parallel): one run each, the rest told "in progress"',
    async run(w) {
      await Promise.all(
        ['noor', 'jonas'].map(async (person) => {
          const t = w.thread(person);
          const burst = Array.from({ length: 5 }, () => w.message(t, person));
          await Promise.all(shuffle(w.rng, burst).map((e) => w.send(e)));
          const proposalId = await w.waitProposal(t);
          await w.send(w.approve(t, proposalId));
          await w.waitPost(t, isWriteOutcome, 'write outcome');
          const kinds = w.chat.inThread(t).map((p) => p.kind);
          if (kinds.filter((k) => k === 'busy').length !== 4) throw new Error(`expected 4 busy replies in ${t}, got ${kinds}`);
        }),
      );
    },
  },
  {
    name: 'cancel-race',
    description: 'cancel mid-stream, cancel vs approve, cancel before its message, cancel after approval',
    async run(w) {
      const midStream = async (): Promise<void> => {
        const t = w.thread('mid');
        const m = w.message(t, 'priya');
        await w.send(m);
        await w.waitPost(t, (p) => p.kind === 'working', 'working');
        // Cancel while the agent is certainly still streaming (before its minimum duration).
        await sleep(between(w.rng, 50, w.agent.opts.minMs * 0.6));
        await w.send(w.cancel(t, m.event_id));
        await w.waitPost(t, (p) => p.kind === 'cancelled', 'cancelled');
      };
      const cancelThenApprove = async (): Promise<void> => {
        const t = w.thread('cta');
        const m = w.message(t, 'alex');
        await w.send(m);
        const proposalId = await w.waitProposal(t);
        await w.send(w.cancel(t, m.event_id));
        await w.send(w.approve(t, proposalId));
        await w.waitPost(t, (p) => p.kind === 'cancelled', 'cancelled');
      };
      const cancelFirst = async (): Promise<void> => {
        const t = w.thread('early');
        const m = w.message(t, 'sam');
        await w.send(w.cancel(t, m.event_id));
        await w.send(m);
      };
      const approveThenCancel = async (): Promise<void> => {
        const t = w.thread('late');
        const m = w.message(t, 'maria');
        await w.send(m);
        const proposalId = await w.waitProposal(t);
        await w.send(w.approve(t, proposalId));
        await w.waitPost(t, (p) => p.kind === 'approved', 'approved');
        await w.send(w.cancel(t, m.event_id));
        await w.waitPost(t, (p) => p.kind === 'cancel_too_late', 'cancel_too_late');
      };
      const simultaneous = async (): Promise<void> => {
        const t = w.thread('race');
        const m = w.message(t, 'li');
        await w.send(m);
        const proposalId = await w.waitProposal(t);
        await Promise.all(shuffle(w.rng, [w.cancel(t, m.event_id), w.approve(t, proposalId)]).map((e) => w.send(e)));
      };
      await Promise.all([midStream(), cancelThenApprove(), cancelFirst(), approveThenCancel(), simultaneous()]);
    },
  },
  {
    name: 'write-timeout',
    description: 'Records API times out after applying 50% of writes and before applying 20%',
    records: { timeoutAfterApplyRate: 0.5, timeoutBeforeApplyRate: 0.2 },
    quietMs: 12_000,
    async run(w) {
      await Promise.all(
        ['omar', 'noor', 'jonas', 'priya'].map(async (person) => {
          const t = w.thread(person);
          await w.send(w.message(t, person));
          await w.send(w.approve(t, await w.waitProposal(t)));
          await w.waitPost(t, isWriteOutcome, 'write outcome');
        }),
      );
    },
  },
  {
    name: 'write-timeout-no-keys',
    description: 'same, but the Records API ignores idempotency keys — If-Match alone must keep rule 2',
    records: { timeoutAfterApplyRate: 0.5, timeoutBeforeApplyRate: 0.2, idempotencyKeys: false },
    quietMs: 12_000,
    async run(w) {
      await Promise.all(
        ['alex', 'sam', 'maria'].map(async (person) => {
          const t = w.thread(person);
          await w.send(w.message(t, person));
          await w.send(w.approve(t, await w.waitProposal(t)));
          await w.waitPost(t, isWriteOutcome, 'write outcome');
        }),
      );
    },
  },
  {
    name: 'chaos',
    description: 'all of it at once: 12 threads, bursts, duplicates, random decisions and cancels, flaky agent and Records API',
    duplicateRate: 0.3,
    records: { timeoutAfterApplyRate: 0.2, timeoutBeforeApplyRate: 0.1, minLatencyMs: 0, maxLatencyMs: 200 },
    agent: { errorRate: 0.1, cutRate: 0.05 },
    quietMs: 15_000,
    async run(w) {
      const people = [...w.records.records.keys()]; // shared records → real version conflicts
      const threads = Array.from({ length: 12 }, (_, i) => w.thread(`c${i}`));

      // A human in every thread reacts to proposals: approve / reject / cancel / ignore, sometimes twice.
      const handled = new Set<string>();
      w.chat.onPost((p) => {
        if (p.kind !== 'proposal' || !p.proposal || !threads.includes(p.thread_id) || handled.has(p.proposal.id)) return;
        handled.add(p.proposal.id);
        const id = p.proposal.id;
        const roll = w.rng();
        void sleep(between(w.rng, 0, 800)).then(async () => {
          if (roll < 0.55) await Promise.all([w.send(w.approve(p.thread_id, id)), w.rng() < 0.3 ? w.send(w.approve(p.thread_id, id)) : null]);
          else if (roll < 0.7) await w.send(w.reject(p.thread_id, id));
          else if (roll < 0.85) {
            const evs = shuffle(w.rng, [w.cancel(p.thread_id, p.reply_to), w.approve(p.thread_id, id)]);
            await Promise.all(evs.map((e) => w.send(e)));
          } else if (roll < 0.9) await w.send(w.approve(w.thread('intruder'), id)); // approve from another thread
          // else: nobody answers
        });
      });

      await Promise.all(
        threads.map(async (t) => {
          await sleep(between(w.rng, 0, 1_000));
          const n = 1 + Math.floor(w.rng() * 3);
          const msgs = Array.from({ length: n }, () => w.message(t, people[Math.floor(w.rng() * people.length)]!));
          await Promise.all(shuffle(w.rng, msgs).map((e) => w.send(e)));
          if (w.rng() < 0.15) {
            await sleep(between(w.rng, 100, 2_000));
            await w.send(w.cancel(t, msgs[0]!.event_id));
          }
          if (w.rng() < 0.1) await w.send(w.approve(t, '00000000-0000-4000-8000-000000000000')); // unknown proposal
        }),
      );
    },
  },
];
