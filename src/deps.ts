import type { AgentClient, ChatClient, RecordsClient } from './clients.js';
import type { Config } from './config.js';
import type { Db } from './db/index.js';

/**
 * Injection points used only by tests to force specific interleavings (PLAN §10:
 * "when unsure about a race, explain the interleaving and add a test for it").
 */
export interface TestHooks {
  /** Inside the message transaction, between the early-cancel check and the run insert (§5.2 race). */
  afterCancelCheck?: (eventId: string) => Promise<void>;
  /** Before an inbox event is applied; throwing simulates a poison event. */
  beforeApplyEvent?: (eventId: string) => Promise<void>;
  /** Before each lease heartbeat of an agent run; throwing simulates the DB being unreachable. */
  beforeHeartbeat?: (jobId: string) => Promise<void>;
  /** Called by the outbox dispatcher while it holds the job row lock, right before the chat call. */
  beforeChatPost?: (jobId: string) => Promise<void>;
}

export interface WorkerDeps {
  db: Db;
  cfg: Config;
  agent: AgentClient;
  records: RecordsClient;
  chat: ChatClient;
  hooks?: TestHooks;
}
