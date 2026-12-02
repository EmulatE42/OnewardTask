import { setTimeout as sleep } from 'node:timers/promises';
import express, { type Express } from 'express';
import { between, seededRng } from './util.js';

/**
 * Fake Agent (PLAN §6). POST /runs {run_id, thread_id, text} → NDJSON stream:
 *   {"type":"chunk","text":"…"}  every chunkMs, for a random 5–30 s (configurable)
 *   {"type":"result","proposal":{record_id, change, expected_version}}   or
 *   {"type":"error","message":"…"}
 * Understands requests like "move Priya's start date to 3 March". Reads the record from the
 * Records API to get the current version. Stops as soon as the client disconnects.
 *
 * Tracks concurrent streams per thread: `violations` lists every time a stream started while
 * another stream of the same thread was still running (rule 3 evidence).
 */

export interface AgentOptions {
  recordsUrl: string;
  minMs: number;
  maxMs: number;
  chunkMs: number;
  errorRate: number;
  /** Probability that the stream is cut mid-way (connection destroyed). */
  cutRate: number;
  seed: number;
}

export interface AgentCall {
  run_id: string;
  thread_id: string;
  text: string;
  started: number;
  ended?: number;
  outcome?: 'result' | 'error' | 'aborted' | 'cut';
}

export interface FakeAgent {
  app: Express;
  opts: AgentOptions;
  calls: AgentCall[];
  violations: { thread_id: string; run_id: string; at: number }[];
  activeTotal(): number;
}

const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'];
const REQUEST_RE = /(?:move|change|set)\s+(\w+)'s\s+start\s+date\s+to\s+(\d{1,2})(?:st|nd|rd|th)?\s+(\w+)/i;

export function parseRequest(text: string): { recordId: string; date: string } | null {
  const m = REQUEST_RE.exec(text);
  if (!m) return null;
  const day = Number(m[2]);
  const month = MONTHS.findIndex((mo) => mo.startsWith(m[3]!.toLowerCase().slice(0, 3)));
  if (month < 0 || day < 1 || day > 31) return null;
  return {
    recordId: m[1]!.toLowerCase(),
    date: `2027-${String(month + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`,
  };
}

export function createFakeAgent(o: Partial<AgentOptions> & { recordsUrl: string }): FakeAgent {
  const opts: AgentOptions = { minMs: 5_000, maxMs: 30_000, chunkMs: 250, errorRate: 0, cutRate: 0, seed: 2, ...o };
  const rng = seededRng(opts.seed);
  const calls: AgentCall[] = [];
  const violations: FakeAgent['violations'] = [];
  const active = new Map<string, number>();

  const app = express();
  app.use(express.json());

  app.post('/runs', async (req, res) => {
    const { run_id, thread_id, text } = req.body as { run_id: string; thread_id: string; text: string };
    const call: AgentCall = { run_id, thread_id, text, started: Date.now() };
    calls.push(call);

    if ((active.get(thread_id) ?? 0) > 0) violations.push({ thread_id, run_id, at: Date.now() });
    active.set(thread_id, (active.get(thread_id) ?? 0) + 1);

    let closed = false;
    res.on('close', () => {
      closed = true;
      active.set(thread_id, (active.get(thread_id) ?? 1) - 1);
      call.ended = Date.now();
      if (!res.writableFinished && !call.outcome) call.outcome = 'aborted'; // client went away
    });

    res.writeHead(200, { 'content-type': 'application/x-ndjson' });
    const line = (obj: unknown): void => {
      if (!closed) res.write(`${JSON.stringify(obj)}\n`);
    };

    const duration = between(rng, opts.minMs, opts.maxMs);
    const cutAt = rng() < opts.cutRate ? rng() * duration : Number.POSITIVE_INFINITY;
    const willError = rng() < opts.errorRate;
    const t0 = Date.now();
    let n = 0;
    while (!closed && Date.now() - t0 < duration) {
      if (Date.now() - t0 >= cutAt) {
        call.outcome = 'cut';
        res.destroy();
        return;
      }
      line({ type: 'chunk', text: `thinking… (${++n})` });
      await sleep(Math.min(opts.chunkMs, Math.max(1, duration - (Date.now() - t0))));
    }
    if (closed) return;

    const finish = (obj: unknown, outcome: AgentCall['outcome']): void => {
      if (closed) return;
      call.outcome = outcome;
      res.end(`${JSON.stringify(obj)}\n`);
    };

    if (willError) return finish({ type: 'error', message: 'model overloaded' }, 'error');
    const parsed = parseRequest(text);
    if (!parsed) return finish({ type: 'error', message: `could not understand: "${text}"` }, 'error');

    try {
      const r = await fetch(`${opts.recordsUrl}/records/${parsed.recordId}`, { signal: AbortSignal.timeout(5_000) });
      if (r.status === 404) return finish({ type: 'error', message: `no employee "${parsed.recordId}"` }, 'error');
      if (!r.ok) return finish({ type: 'error', message: `records HTTP ${r.status}` }, 'error');
      const rec = (await r.json()) as { version: number };
      finish(
        {
          type: 'result',
          proposal: {
            record_id: parsed.recordId,
            change: { start_date: parsed.date },
            expected_version: rec.version,
            summary: `Move ${parsed.recordId}'s start date to ${parsed.date}`,
          },
        },
        'result',
      );
    } catch (err) {
      finish({ type: 'error', message: `records unreachable: ${String(err)}` }, 'error');
    }
  });

  app.get('/_calls', (_req, res) => res.json({ calls, violations }));

  return {
    app,
    opts,
    calls,
    violations,
    activeTotal: () => [...active.values()].reduce((a, b) => a + b, 0),
  };
}
