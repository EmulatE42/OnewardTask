import { z } from 'zod';

/**
 * Chat event format — our assumption, see PLAN §3.
 * - approve / reject: target_id = proposal id (carried by the buttons of our proposal message)
 * - cancel:           target_id = event_id of the message that started the run
 */
const id = z.string().min(1).max(200);
const base = {
  event_id: id,
  thread_id: id,
  user_id: id,
  ts: z.string().max(100).optional(),
};

export const MessageEventSchema = z.object({ ...base, type: z.literal('message'), text: z.string().min(1).max(4000) });
export const CancelEventSchema = z.object({ ...base, type: z.literal('cancel'), target_id: id });
export const ApproveEventSchema = z.object({ ...base, type: z.literal('approve'), target_id: id });
export const RejectEventSchema = z.object({ ...base, type: z.literal('reject'), target_id: id });

export const ChatEventSchema = z.discriminatedUnion('type', [
  MessageEventSchema,
  CancelEventSchema,
  ApproveEventSchema,
  RejectEventSchema,
]);

export type ChatEvent = z.infer<typeof ChatEventSchema>;
export type MessageEvent = z.infer<typeof MessageEventSchema>;
export type CancelEvent = z.infer<typeof CancelEventSchema>;
export type ApproveEvent = z.infer<typeof ApproveEventSchema>;
export type RejectEvent = z.infer<typeof RejectEventSchema>;
