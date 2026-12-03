import { setTimeout as sleep } from 'node:timers/promises';
import express, { type Express, type Response } from 'express';
import { between, seededRng } from './util.js';

/**
 * Fake Records API — the system of record (PLAN §6).
 *
 * - Every record has a version. PUT requires If-Match (the expected version): mismatch → 409.
 * - Idempotency-Key is optional and can be switched off (`idempotencyKeys: false`) to prove the
 *   service is safe with If-Match alone. When off, `last_write_key` is not returned either.
 * - Chaos: a write can time out AFTER it was applied (the brief's failure mode), or before.
 *   "Time out" = never respond; the client's own timeout fires.
 * - `log` holds every write that was actually applied — the primary evidence for rules 1 and 2.
 */

export interface RecordsChaos {
  timeoutAfterApplyRate: number;
  timeoutBeforeApplyRate: number;
  minLatencyMs: number;
  maxLatencyMs: number;
  idempotencyKeys: boolean;
}

export interface AppliedWrite {
  record_id: string;
  /** X-Change-Reference sent by the service (its proposal id). */
  reference: string | null;
  idempotency_key: string | null;
  if_match: number;
  version: number;
  change: Record<string, unknown>;
  at: number;
}

interface StoredRecord {
  data: Record<string, unknown>;
  version: number;
  last_write_key: string | null;
}

export const DEFAULT_PEOPLE: Record<string, Record<string, unknown>> = {
  priya: { name: 'Priya', start_date: '2027-02-01' },
  alex: { name: 'Alex', start_date: '2027-01-15' },
  sam: { name: 'Sam', start_date: '2027-04-01' },
  maria: { name: 'Maria', start_date: '2027-03-10' },
  li: { name: 'Li', start_date: '2027-05-20' },
  omar: { name: 'Omar', start_date: '2027-06-01' },
  noor: { name: 'Noor', start_date: '2027-02-14' },
  jonas: { name: 'Jonas', start_date: '2027-07-07' },
};

export interface FakeRecords {
  app: Express;
  /** Test hooks. afterApply returning true → the write stays applied but is never answered. */
  hooks: { afterApply?: (w: AppliedWrite) => boolean };
  chaos: RecordsChaos;
  log: AppliedWrite[];
  records: Map<string, StoredRecord>;
  /** Overwrite a record directly (simulates someone else changing it). */
  set(id: string, data: Record<string, unknown>, version: number): void;
  reset(people?: Record<string, Record<string, unknown>>): void;
}

export function createFakeRecords(
  opts: { seed?: number; chaos?: Partial<RecordsChaos>; people?: Record<string, Record<string, unknown>> } = {},
): FakeRecords {
  const rng = seededRng(opts.seed ?? 1);
  const chaos: RecordsChaos = {
    timeoutAfterApplyRate: 0,
    timeoutBeforeApplyRate: 0,
    minLatencyMs: 0,
    maxLatencyMs: 0,
    idempotencyKeys: true,
    ...opts.chaos,
  };
  const records = new Map<string, StoredRecord>();
  const keys = new Map<string, unknown>();
  const log: AppliedWrite[] = [];
  const hooks: FakeRecords['hooks'] = {};

  const reset = (people = opts.people ?? DEFAULT_PEOPLE): void => {
    records.clear();
    keys.clear();
    log.length = 0;
    for (const [id, data] of Object.entries(people)) records.set(id, { data: { ...data }, version: 1, last_write_key: null });
  };
  reset();

  const view = (id: string, r: StoredRecord) => ({
    id,
    data: r.data,
    version: r.version,
    ...(chaos.idempotencyKeys && { last_write_key: r.last_write_key }),
  });

  /** Simulated timeout: keep the connection open and never answer. */
  const hang = (_res: Response): void => {};

  const latency = async (): Promise<void> => {
    if (chaos.maxLatencyMs > 0) await sleep(between(rng, chaos.minLatencyMs, chaos.maxLatencyMs));
  };

  const app = express();
  app.use(express.json());

  app.get('/records/:id', async (req, res) => {
    await latency();
    const r = records.get(req.params.id);
    if (!r) {
      res.status(404).json({ error: 'not found' });
      return;
    }
    res.json(view(req.params.id, r));
  });

  app.put('/records/:id', async (req, res) => {
    await latency();
    const id = req.params.id;
    const r = records.get(id);
    if (!r) {
      res.status(404).json({ error: 'not found' });
      return;
    }
    const ifMatch = Number(req.get('if-match'));
    if (!Number.isInteger(ifMatch)) {
      res.status(428).json({ error: 'If-Match required' });
      return;
    }
    const key = req.get('idempotency-key') ?? null;
    if (chaos.idempotencyKeys && key && keys.has(key)) {
      res.json(keys.get(key)); // replay of an already-applied request — no second write
      return;
    }
    if (rng() < chaos.timeoutBeforeApplyRate) return hang(res);
    if (r.version !== ifMatch) {
      res.status(409).json({ error: 'version mismatch', version: r.version });
      return;
    }

    const change = (req.body?.data ?? {}) as Record<string, unknown>;
    r.data = { ...r.data, ...change };
    r.version += 1;
    r.last_write_key = key;
    const applied: AppliedWrite = {
      record_id: id,
      reference: req.get('x-change-reference') ?? null,
      idempotency_key: key,
      if_match: ifMatch,
      version: r.version,
      change,
      at: Date.now(),
    };
    log.push(applied);
    const body = view(id, r);
    if (chaos.idempotencyKeys && key) keys.set(key, body);
    if (hooks.afterApply?.(applied)) return hang(res);

    if (rng() < chaos.timeoutAfterApplyRate) return hang(res); // applied, but the caller never hears
    res.json(body);
  });

  // ---- admin endpoints (for manual poking and the scenario runner)
  app.get('/_log', (_req, res) => res.json(log));
  app.get('/_records', (_req, res) => res.json(Object.fromEntries([...records].map(([id, r]) => [id, view(id, r)]))));
  app.post('/_chaos', (req, res) => {
    Object.assign(chaos, req.body);
    res.json(chaos);
  });
  app.post('/_reset', (_req, res) => {
    reset();
    res.sendStatus(204);
  });

  return {
    app,
    hooks,
    chaos,
    log,
    records,
    reset,
    set(id, data, version) {
      records.set(id, { data, version, last_write_key: null });
    },
  };
}
