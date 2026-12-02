import { setTimeout as sleep } from 'node:timers/promises';
import express, { type Express } from 'express';
import { between, seededRng, type Rng } from './util.js';

/**
 * Fake Chat platform (PLAN §6), two halves:
 *
 * Receiver — what the service posts back: POST /threads/:id/messages. Dedupes on message_id
 * (posting is at-least-once). Every post is stored with the time it arrived.
 *
 * Sender — delivers events to the service like the real platform: at-least-once, retries any
 * delivery that is not acked (2xx) within 3 s, optionally sends random duplicates, and records the
 * latency of every delivery attempt (rule 5 evidence).
 */

// ------------------------------------------------------------------ receiver

export interface ReceivedPost {
  thread_id: string;
  message_id: string;
  reply_to: string;
  kind: string;
  text: string;
  run_id: string | null;
  proposal?: { id: string; record_id: string; change: Record<string, unknown>; expected_version: number };
  received_at: number;
}

export interface FakeChat {
  app: Express;
  posts: ReceivedPost[];
  inThread(threadId: string): ReceivedPost[];
  onPost(cb: (p: ReceivedPost) => void): void;
  /** Fail this fraction of incoming posts with 503 (chat outage). */
  failRate: number;
  /** Re-deliveries of an already stored message_id (at-least-once posting, deduped). */
  duplicatesDropped: number;
  /** Test hook. afterStore returning true → the post is stored but never acknowledged. */
  hooks: { afterStore?: (p: ReceivedPost) => boolean };
}

export function createFakeChat(opts: { seed?: number } = {}): FakeChat {
  const rng = seededRng(opts.seed ?? 3);
  const posts: ReceivedPost[] = [];
  const seen = new Set<string>();
  const listeners: ((p: ReceivedPost) => void)[] = [];

  const chat: FakeChat = {
    app: express(),
    posts,
    failRate: 0,
    duplicatesDropped: 0,
    hooks: {},
    inThread: (t) => posts.filter((p) => p.thread_id === t),
    onPost: (cb) => listeners.push(cb),
  };
  const app = chat.app;
  app.use(express.json());

  app.post('/threads/:id/messages', (req, res) => {
    if (rng() < chat.failRate) {
      res.sendStatus(503);
      return;
    }
    const body = req.body as Omit<ReceivedPost, 'thread_id' | 'received_at'>;
    if (!seen.has(body.message_id)) {
      seen.add(body.message_id);
      const post: ReceivedPost = { ...body, run_id: body.run_id ?? null, thread_id: req.params.id, received_at: Date.now() };
      posts.push(post);
      for (const l of listeners) l(post);
      if (chat.hooks.afterStore?.(post)) return; // stored, but the sender never hears back
    } else {
      chat.duplicatesDropped++;
    }
    res.sendStatus(200);
  });
  app.get('/threads/:id/messages', (req, res) => res.json(chat.inThread(req.params.id)));
  app.get('/_messages', (_req, res) => res.json(posts));

  return chat;
}

// ------------------------------------------------------------------ sender

export interface ChatEventOut {
  event_id: string;
  type: 'message' | 'cancel' | 'approve' | 'reject';
  thread_id: string;
  user_id: string;
  text?: string;
  target_id?: string;
}

export interface Delivery {
  started: number;
  latencyMs: number;
  status: number | null; // null = timeout / network error
  duplicate: boolean;
}

export interface SentEvent {
  event: ChatEventOut;
  deliveries: Delivery[];
  /** Time of the first 2xx. */
  ackedAt?: number;
}

export interface ChatSender {
  send(event: ChatEventOut): Promise<SentEvent>;
  all(): SentEvent[];
  /** Resolves when no delivery (incl. retries / duplicates) is in flight. */
  drain(): Promise<void>;
  stop(): void;
}

export function createChatSender(o: {
  serviceUrl: string;
  rng?: Rng;
  duplicateRate?: number;
  maxDuplicateDelayMs?: number;
  ackTimeoutMs?: number;
  retryDelayMs?: number;
}): ChatSender {
  const rng = o.rng ?? seededRng(4);
  const ackTimeoutMs = o.ackTimeoutMs ?? 3_000;
  const sent = new Map<string, SentEvent>();
  const inflight = new Set<Promise<unknown>>();
  let stopped = false;

  const track = <T>(p: Promise<T>): Promise<T> => {
    inflight.add(p);
    void p.finally(() => inflight.delete(p));
    return p;
  };

  const deliverOnce = async (rec: SentEvent, duplicate: boolean): Promise<number | null> => {
    const started = Date.now();
    let status: number | null = null;
    try {
      const res = await fetch(`${o.serviceUrl}/events`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(rec.event),
        signal: AbortSignal.timeout(ackTimeoutMs),
      });
      status = res.status;
      await res.arrayBuffer();
    } catch {
      status = null;
    }
    rec.deliveries.push({ started, latencyMs: Date.now() - started, status, duplicate });
    if (status !== null && status >= 200 && status < 300 && rec.ackedAt === undefined) rec.ackedAt = Date.now();
    return status;
  };

  const sendWithRetry = async (rec: SentEvent): Promise<SentEvent> => {
    for (;;) {
      const status = await deliverOnce(rec, false);
      if (status !== null && status < 500) return rec; // 2xx acked; 4xx = rejected, the platform gives up
      if (stopped) return rec;
      await sleep(o.retryDelayMs ?? 200); // not acked within 3 s (or 5xx) → redeliver
    }
  };

  return {
    send(event) {
      const rec: SentEvent = sent.get(event.event_id) ?? { event, deliveries: [] };
      sent.set(event.event_id, rec);
      if (rng() < (o.duplicateRate ?? 0)) {
        const delay = between(rng, 0, o.maxDuplicateDelayMs ?? 1_000);
        void track(sleep(delay).then(() => (stopped ? null : deliverOnce(rec, true))));
      }
      return track(sendWithRetry(rec));
    },
    all: () => [...sent.values()],
    async drain() {
      while (inflight.size > 0) await Promise.allSettled([...inflight]);
    },
    stop() {
      stopped = true;
    },
  };
}
