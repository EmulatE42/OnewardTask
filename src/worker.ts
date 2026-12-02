import { setTimeout as sleep } from 'node:timers/promises';
import { errorMessage } from './db/index.js';
import type { WorkerDeps } from './deps.js';
import { runAgentJob } from './handlers/agent.js';
import { processNextEvent } from './handlers/events.js';
import { dispatchNextPost } from './handlers/outbox.js';
import { runWriteJob } from './handlers/write.js';
import { claimJob } from './jobs.js';

export interface Worker {
  /** Stops all loops and waits for them. Correctness never depends on calling this (rule 6). */
  stop(): Promise<void>;
}

/**
 * Starts all worker loops in this process. Every loop only coordinates through Postgres
 * (SKIP LOCKED, leases, advisory locks), so several processes can run the same loops safely.
 */
export function startWorker(deps: WorkerDeps): Worker {
  const { cfg } = deps;
  const stop = new AbortController();

  const loop = async (name: string, step: () => Promise<boolean>): Promise<void> => {
    while (!stop.signal.aborted) {
      let didWork = false;
      try {
        didWork = await step();
      } catch (err) {
        console.error(`[worker:${name}] ${errorMessage(err)}`);
      }
      if (!didWork && !stop.signal.aborted) {
        await sleep(cfg.pollMs, undefined, { signal: stop.signal }).catch(() => {});
      }
    }
  };

  const loops: Promise<void>[] = [];
  const spawn = (name: string, n: number, step: () => Promise<boolean>): void => {
    for (let i = 0; i < n; i++) loops.push(loop(`${name}-${i}`, step));
  };

  spawn('inbox', cfg.inboxConcurrency, () => processNextEvent(deps));
  spawn('agent', cfg.agentConcurrency, async () => {
    const job = await claimJob(deps.db, ['run_agent'], cfg.leaseMs);
    if (!job) return false;
    await runAgentJob(deps, job, stop.signal);
    return true;
  });
  spawn('write', cfg.writeConcurrency, async () => {
    const job = await claimJob(deps.db, ['write_record'], cfg.leaseMs);
    if (!job) return false;
    await runWriteJob(deps, job);
    return true;
  });
  spawn('outbox', cfg.outboxConcurrency, () => dispatchNextPost(deps));

  return {
    async stop() {
      stop.abort();
      await Promise.all(loops);
    },
  };
}
