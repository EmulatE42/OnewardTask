import { z } from 'zod';

// ---------------------------------------------------------------- Agent

export const AgentResultSchema = z.object({
  record_id: z.string().min(1),
  change: z.record(z.string(), z.unknown()),
  expected_version: z.number().int().nonnegative(),
  summary: z.string().optional(),
});
export type AgentResult = z.infer<typeof AgentResultSchema>;

export interface AgentClient {
  /** Streams for 5–30 s and resolves with a proposed change. Must stop when `signal` aborts. */
  run(input: { runId: string; threadId: string; text: string }, signal: AbortSignal): Promise<AgentResult>;
}

/**
 * Agent over HTTP, NDJSON stream: `{"type":"chunk",...}` lines, then one
 * `{"type":"result","proposal":{...}}` or `{"type":"error","message":"..."}`.
 * Stream chunks are not forwarded to the chat (we only post status + the proposal).
 */
export function httpAgentClient(baseUrl: string, timeoutMs: number): AgentClient {
  return {
    async run(input, signal) {
      const res = await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ run_id: input.runId, thread_id: input.threadId, text: input.text }),
        signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]),
      });
      if (!res.ok || !res.body) throw new Error(`agent HTTP ${res.status}`);

      const decoder = new TextDecoder();
      let buf = '';
      for await (const chunk of res.body) {
        buf += decoder.decode(chunk, { stream: true });
        let nl: number;
        while ((nl = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, nl).trim();
          buf = buf.slice(nl + 1);
          if (!line) continue;
          const msg = JSON.parse(line) as { type?: string; proposal?: unknown; message?: string };
          if (msg.type === 'result') return AgentResultSchema.parse(msg.proposal);
          if (msg.type === 'error') throw new Error(`agent error: ${msg.message ?? 'unknown'}`);
        }
      }
      throw new Error('agent stream ended without a result');
    },
  };
}

// ---------------------------------------------------------------- Records API

export interface RecordView {
  id: string;
  data: Record<string, unknown>;
  version: number;
  /** Only present if the Records API supports idempotency keys — never relied on for safety. */
  last_write_key?: string | null;
}

export type PutOutcome =
  | { kind: 'ok'; record: RecordView }
  | { kind: 'conflict' } // 409: If-Match did not match the current version
  | { kind: 'not_found' }
  | { kind: 'unknown'; error: string }; // timeout / network / 5xx — may or may not have been applied

export interface RecordsClient {
  put(
    recordId: string,
    req: {
      expectedVersion: number;
      idempotencyKey: string;
      /** Audit reference (our proposal id), sent as X-Change-Reference. Not used for safety. */
      reference: string;
      change: Record<string, unknown>;
    },
  ): Promise<PutOutcome>;
  /** Throws on timeout / network / 5xx. */
  get(recordId: string): Promise<RecordView | null>;
}

export function httpRecordsClient(baseUrl: string, timeoutMs: number): RecordsClient {
  return {
    async put(recordId, req) {
      try {
        const res = await fetch(`${baseUrl}/records/${encodeURIComponent(recordId)}`, {
          method: 'PUT',
          headers: {
            'content-type': 'application/json',
            'if-match': String(req.expectedVersion),
            'idempotency-key': req.idempotencyKey,
            'x-change-reference': req.reference,
          },
          body: JSON.stringify({ data: req.change }),
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (res.status === 200) return { kind: 'ok', record: (await res.json()) as RecordView };
        if (res.status === 409) return { kind: 'conflict' };
        if (res.status === 404) return { kind: 'not_found' };
        return { kind: 'unknown', error: `HTTP ${res.status}` };
      } catch (err) {
        return { kind: 'unknown', error: err instanceof Error ? err.message : String(err) };
      }
    },
    async get(recordId) {
      const res = await fetch(`${baseUrl}/records/${encodeURIComponent(recordId)}`, {
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (res.status === 404) return null;
      if (!res.ok) throw new Error(`records GET HTTP ${res.status}`);
      return (await res.json()) as RecordView;
    },
  };
}

// ---------------------------------------------------------------- Chat (outgoing posts)

export interface ChatPost {
  /** Idempotency key for the post; the chat dedupes on it (posting is at-least-once). */
  message_id: string;
  /** event_id of the chat message this post answers. */
  reply_to: string;
  kind: string;
  text: string;
  run_id?: string | null;
  proposal?: { id: string; record_id: string; change: Record<string, unknown>; expected_version: number };
}

export interface ChatClient {
  /** Throws on failure or timeout. */
  post(threadId: string, msg: ChatPost): Promise<void>;
}

export function httpChatClient(baseUrl: string, timeoutMs: number): ChatClient {
  return {
    async post(threadId, msg) {
      const res = await fetch(`${baseUrl}/threads/${encodeURIComponent(threadId)}/messages`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(msg),
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!res.ok) throw new Error(`chat HTTP ${res.status}`);
    },
  };
}
