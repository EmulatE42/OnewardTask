# DECISIONS

## What is built
One TypeScript service (Express 5, Postgres via plain `pg`) between the chat, the agent and the Records API.
- **Ingest:** `POST /events` validates the event (zod), runs `INSERT … ON CONFLICT (event_id) DO NOTHING` and acks. Nothing else runs in the request path, and ingest has its own connection pool.
- **Workers:** inbox processing; leased, heartbeated and fenced `run_agent` / `write_record` jobs; an outbox dispatcher for chat posts. They coordinate only through Postgres (`SKIP LOCKED`, leases, per-thread advisory locks), so several instances can run side by side. Recovery after a crash is implicit: expired leases are reclaimed, and unprocessed events and unsent posts are still in their tables.
- **No broker.** Queue and outbox are tables, so a state change and the work it causes commit together.
- **Fakes:** an at-least-once chat (3 s ack timeout, duplicates, dedupes our posts); an agent that streams for 5–30 s and stops on disconnect; a versioned Records API that can time out after or before applying a write. `npm run fakes` runs 7 scenarios and checks rules 1–5 black-box, only from what the fakes saw.
- **67 tests:** one file per rule against the real fakes; race tests forcing specific interleavings via hooks; a crash test that SIGKILLs the service (a child process) at targeted moments and 8× at random under load.

## Assumptions
- `approve`/`reject` carry the proposal id; `cancel` carries the request message's event id. Unknown ids and ids from another thread are ignored. Invalid events get 400.
- Anyone in the thread may approve. A pending proposal does not block a new request; rule 3 is about agent runs.
- Cancel after approval is too late; the thread is told.
- Rule 4 holds from the moment the cancel is **acked**: an acked cancel blocks approval and holds the run's posts.
- The brief promises versions only, so write safety relies on `If-Match` alone; `Idempotency-Key` is an extra.
- The agent stops when we close the connection.

## Transaction boundaries
Transactions are short state changes; calls to the agent and the Records API happen between them. Locks are always taken in the order run → proposal → job.

| Transaction | Atomic together | Why |
|---|---|---|
| Ingest | one INSERT | ack = durably stored; duplicates absorbed by the PK |
| One inbox event | state change + resulting jobs/posts + `processed_at`, under a per-thread advisory lock | a crash before commit means the event is simply processed again. Without the lock, a concurrent message and cancel miss each other's uncommitted rows and the cancel is lost (tested) |
| Approve | proposal `approved` + `writes` row (`UNIQUE(proposal_id)`) + write job | an approval and its single write intent are one fact |
| Agent result | `UPDATE runs … WHERE status='running'` + proposal + post + fenced job | a run cancelled meanwhile matches 0 rows; a worker that lost its lease cannot commit |
| Outbox post | job row lock **held during the chat call** | cancel's DELETE of pending posts waits, so a post is sent before the cancel commits, or never |

**Writes:** a retry after a landed write gets 409, because the version moved. After a timeout we read the record back only to tell the user the outcome, and retry only if the version is unchanged. **Agent runs:** while streaming, the worker heartbeats its lease, polls for cancel, and stops itself at 80% of the lease if it cannot renew it, before anyone can reclaim the run.

## What I cut, and why
- **Restarting an agent run after a crash.** The run fails and the user asks again: no risk of two proposals for one request.
- **Automatic re-proposal after a version conflict.** The user is told the record changed.
- **Approver permissions.** Out of scope by the brief, but the biggest real gap: a requester can approve their own change.
- **Streaming agent output to the chat; post ordering.**
- **Ops:** dead-letter tooling, metrics, alerting (logs only), retention of `inbox_events`/`jobs`.

## Failures I know about
- **Duplicate posts:** a crash between sending a post and committing it re-sends the post. `message_id` lets the chat dedupe; a real chat may not.
- **Post order:** a retried post can be overtaken by a later one.
- **Wrong outcome message:** after a timed-out write, if someone else writes before our read-back, we report "conflict" although ours landed. Still at most one write.
- **Unknown write outcome:** if retries run out, the user is told "could not confirm; written at most once; check the record".
- **DB down → no acks** (500, the chat retries). Acking unstored events would lose approvals and cancels.
- **Recovery delay:** up to `LEASE_MS` (30 s); the thread stays busy meanwhile.
- **Post in flight:** a post already in flight when a cancel is acked can still arrive.
- **A cancel that always fails** retries forever by design, holding its run's posts.

## What changes at 100× load
The bottleneck is not the queue. It is the agent (LLM latency, cost and limits), the Records API's rate limits and DB connections.
- **More instances on the same Postgres** — already safe.
- **Limits:** global and per-tenant caps on concurrent agent runs ("queued" reply when full); rate limiting and backoff towards the Records API.
- **Database:** pgbouncer (transaction-scoped advisory locks work with transaction pooling); partition and prune `inbox_events`/`jobs`; `LISTEN/NOTIFY` instead of polling.
- **Broker:** add one (e.g. Kafka keyed by `thread_id`) only when other systems need the events or Postgres write throughput is the limit. The outbox stays either way. Kafka is a poor queue for 30 s jobs: no per-message retry or delay, and a slow message blocks its partition.

## Where the AI tool was wrong, and how I noticed
I used Claude Code for most of the implementation and treated its output as a draft. I checked it three ways: a review of the code against each rule, disabling every fix to see a test go red, and the randomized crash test from my plan.

1. **A cancelled run freed its thread before the agent stopped (rule 3).** The design assumed "cancelled in the DB" means "agent stopped". The random crash test reported two agent streams in one thread. The timestamps showed a 15 ms overlap unrelated to any crash: the old stream only stopped at its next cancel poll. Fix: a `cancelling` state that keeps the thread busy until the stream ends, plus a regression test.
2. **All 23 initial tests passed on the first run, yet the review against the rules found four holes:**
   - a cancel could be dead-lettered after five fast transient failures (rule 4);
   - an acked cancel could be overtaken by a later approve;
   - when a write's outcome was unknown, the bot claimed "Nothing was changed";
   - after a lost lease, the old stream could overlap a new run.
3. **A lost increment in poison-event handling.** The failure was counted after a ROLLBACK, which had already released the row lock. It surfaced as a flaky test while checking that tests fail without their fixes. Fix: a savepoint.
4. **Tests that proved less than they claimed.** Disabling both outbox protections failed only one test, so I added a chat-outage test. In `--fast` mode the cancel-mid-stream scenario never actually cancelled mid-stream (`agentAborted=0` in its stats).
