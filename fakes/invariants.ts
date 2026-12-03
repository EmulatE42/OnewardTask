import type { AgentCall } from './agent.js';
import type { ReceivedPost, SentEvent } from './chat.js';
import type { AppliedWrite } from './records.js';

/**
 * Black-box check of rules 1–5 from what the fakes observed — no access to the service's DB:
 *   - what the chat sent (events + delivery/ack times),
 *   - what the service posted back (with reply_to = request event id),
 *   - every write the Records API actually applied (with the proposal id as change reference),
 *   - agent streams per thread.
 */

export interface InvariantInput {
  sent: SentEvent[];
  posts: ReceivedPost[];
  writes: AppliedWrite[];
  agentCalls: AgentCall[];
  agentViolations: { thread_id: string; run_id: string; at: number }[];
  /** A post already in flight when a cancel was acked may land up to this much later. */
  inFlightSlackMs: number;
}

export interface InvariantReport {
  ok: boolean;
  violations: string[];
  stats: Record<string, number>;
}

export function checkInvariants(i: InvariantInput): InvariantReport {
  const v: string[] = [];
  const events = i.sent.map((s) => s.event);
  const acked = i.sent.filter((s) => s.ackedAt !== undefined);
  const ackedAt = (id: string): number | undefined => i.sent.find((s) => s.event.event_id === id)?.ackedAt;

  const proposals = new Map<string, ReceivedPost>(); // proposal id → proposal post
  for (const p of i.posts) if (p.kind === 'proposal' && p.proposal) proposals.set(p.proposal.id, p);

  // ---- Rule 1: every write corresponds to a posted proposal that a person approved, exactly as proposed.
  for (const w of i.writes) {
    const prop = w.reference ? proposals.get(w.reference) : undefined;
    if (!prop) {
      v.push(`R1: write to ${w.record_id} (ref ${w.reference}) has no matching proposal posted in chat`);
      continue;
    }
    const approvals = acked.filter(
      (s) => s.event.type === 'approve' && s.event.target_id === w.reference && s.event.thread_id === prop.thread_id,
    );
    if (approvals.length === 0) v.push(`R1: write for proposal ${w.reference} without an acked approve in its thread`);
    const p = prop.proposal!;
    if (w.record_id !== p.record_id || w.if_match !== p.expected_version || JSON.stringify(w.change) !== JSON.stringify(p.change)) {
      v.push(`R1: write for proposal ${w.reference} differs from the proposal that was approved`);
    }
  }

  // ---- Rule 2: at most one write per proposal (= per approval).
  const perProposal = new Map<string, number>();
  for (const w of i.writes) perProposal.set(String(w.reference), (perProposal.get(String(w.reference)) ?? 0) + 1);
  for (const [ref, n] of perProposal) if (n > 1) v.push(`R2: proposal ${ref} was written ${n} times`);

  // ---- Rule 3: never two agent streams at once in one thread; busy requests are told.
  for (const x of i.agentViolations) v.push(`R3: second agent stream in thread ${x.thread_id} (run ${x.run_id})`);
  // Every acked request gets an answer: a run ("working…"), "in progress", or a cancel confirmation.
  for (const s of acked) {
    if (s.event.type !== 'message') continue;
    if (!i.posts.some((p) => p.reply_to === s.event.event_id)) {
      v.push(`R3: message ${s.event.event_id} got no reply (no run, no "in progress", no cancel confirmation)`);
    }
  }

  // ---- Rule 4: after an (effective) cancel is acked, the run posts nothing more and its proposal
  // is never written unless it had been approved before the cancel.
  for (const c of acked) {
    if (c.event.type !== 'cancel') continue;
    const req = c.event.target_id!;
    const T = c.ackedAt!;
    const tooLate = i.posts.some((p) => p.reply_to === req && p.kind === 'cancel_too_late');
    if (tooLate) continue; // cancel arrived after the approval — rule 4 does not apply
    for (const p of i.posts) {
      if (p.reply_to === req && p.run_id && p.received_at > T + i.inFlightSlackMs) {
        v.push(`R4: run-bound post "${p.kind}" for request ${req} arrived ${p.received_at - T} ms after its cancel was acked`);
      }
    }
    for (const prop of [...proposals.values()].filter((p) => p.reply_to === req)) {
      const firstApprove = Math.min(
        ...acked.filter((s) => s.event.type === 'approve' && s.event.target_id === prop.proposal!.id).map((s) => s.ackedAt!),
      );
      const written = i.writes.some((w) => w.reference === prop.proposal!.id);
      if (written && !(firstApprove < T)) v.push(`R4: proposal ${prop.proposal!.id} was written although its cancel came first`);
    }
  }

  // ---- Rule 5: every delivery attempt was acked within 3 s (and none needed a retry).
  let slow = 0;
  let maxLatency = 0;
  for (const s of i.sent) {
    for (const d of s.deliveries) {
      maxLatency = Math.max(maxLatency, d.latencyMs);
      if (d.status === null || d.status >= 500 || d.latencyMs >= 3_000) slow++;
    }
  }
  if (slow > 0) v.push(`R5: ${slow} deliveries were not acked within 3 s`);

  return {
    ok: v.length === 0,
    violations: v,
    stats: {
      events: events.length,
      deliveries: i.sent.reduce((n, s) => n + s.deliveries.length, 0),
      maxAckMs: maxLatency,
      agentRuns: i.agentCalls.length,
      agentAborted: i.agentCalls.filter((c) => c.outcome === 'aborted').length,
      proposals: proposals.size,
      writes: i.writes.length,
      posts: i.posts.length,
    },
  };
}
