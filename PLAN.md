# PLAN.md — Oneward take-home: implementation plan & agreed decisions

> Handoff document. Everything below was agreed during planning. Read it fully before writing code.
> If something here turns out to be wrong or impossible, stop and say so — do not silently deviate.

---

## 0. The assignment (summary)

Build a TypeScript service that sits between a **chat platform**, an **AI agent** and an
**HR system of record (Records API)**. Someone writes a request in a chat thread
("move Priya's start date to 3 March"), the agent proposes a change, a person approves or
rejects it in the thread, and only approved changes are written.

**Integrations (all faked by us):**
- **Chat** — POSTs events to our HTTP endpoint. At-least-once delivery, retries anything not
  acked within 3 s, events can arrive out of order or in bursts. Types: `message`, `cancel`,
  `approve`, `reject`.
- **Agent** — given a request, streams output for 5–30 s, then returns a proposed change.
- **Records API** — every record has a version. A write sometimes times out *after* it was applied.

**Rules:**
1. No record is written unless a person approves that exact proposal.
2. One approval writes at most once, however many times its event is delivered.
3. A thread has at most one agent run at a time. A new request in a busy thread does not start
   a run; the thread is told one is in progress.
4. A cancelled run posts nothing more, and its proposal cannot be approved.
5. Every event is acknowledged within 3 s.
6. The service can be killed and restarted at any moment without breaking rules 1–4.

**Deliverables:**
- One command to start the service, one to run the fakes against it.
- Tests that prove the rules hold.
- `DECISIONS.md` (max 2 pages): what was built, what was cut and why, transaction boundaries and
  why, known failures, what changes at 100× load, **at least one place where the AI tool was wrong
  and how it was noticed**.
- Optional: AI session summary.

**Time box:** the company asks for 2.5 h; we have decided **not** to optimise for it — correctness
and test coverage come first. Still prefer a small, correct service over breadth.
Not needed: real chat app, real LLM, UI, auth, deployment.

---

## 1. Tech stack

| Choice | Why |
|---|---|
| Node 20+, TypeScript | Required. |
| Express 5 (+ `@types/express`) | Familiar, minimal, enough for a single webhook endpoint. Express 5 forwards rejected promises from async handlers to the error handler. (Not NestJS — too heavy.) |
| zod | Validates incoming events (Express has no built-in schema validation); also gives TS types for events. |
| **Postgres** (docker-compose) | Real concurrency semantics, `FOR UPDATE SKIP LOCKED`, lets us run multiple workers/instances and prove crash safety. |
| `pg` (node-postgres) | Plain SQL, explicit transactions. No ORM — transaction boundaries must be visible. |
| Vitest | Native TS, fast, fake timers. |
| supertest | Tests hit the Express app in-process. |
| Testcontainers (optional) | Tests start their own Postgres. |
| fast-check (optional) | Property-based tests for event orderings. |

**No separate message broker.** The job queue is a Postgres table so a state change and the jobs
it causes commit in **one transaction** (transactional outbox). A broker (Redis/BullMQ/Kafka)
would reintroduce the dual-write problem without benefit at this scale.

---

## 2. Architecture

```
 Fake Chat ──events──▶  SERVICE  ──stream──▶ Fake Agent
     ▲                 (Postgres)
     └────replies──────    │
                           └──versioned write──▶ Fake Records API
```

### Service (`src/`, port 3000)
- **HTTP layer (Express):** `app.use(express.json())`; `POST /events` → validate body with zod
  (invalid → 400) → `INSERT INTO inbox_events … ON CONFLICT (event_id) DO NOTHING` → `res.sendStatus(200)`
  only **after** the insert has committed (ack = durably stored). **No other logic, no external calls
  in the request path.** DB error → 500, so the chat retries. `GET /health` optional.
  Keep the Express app in `src/app.ts` (exported `createApp(deps)`), and `listen()` in `src/server.ts`,
  so tests can use supertest without opening a port.
- **Worker** (same process, configurable concurrency) — loops claiming work with
  `FOR UPDATE SKIP LOCKED`:
  - process inbox events (state transitions),
  - `run_agent` jobs,
  - `write_record` jobs,
  - `post_message` jobs (outbox → chat).
- **Recovery on startup** (and continuously via leases): expired job leases are reclaimed;
  runs orphaned by a crash are closed (see §5).

The service does **not** understand language or decide what to change (agent does that) and
does **not** store HR data (Records API does).

### Golden rules for the code
- **Transactions are short state changes. Network calls happen between transactions, never inside
  one** — the single exception is `post_message` (see §5.5), which deliberately holds a row lock.
- **Every state transition is a conditional update:** `UPDATE … SET status='x' WHERE id=$1 AND status='y' RETURNING …`.
  Zero rows = someone else won the race → do nothing (or reply accordingly).
- **Invariants are enforced by the database** (unique indexes, conditional updates), not by
  in-memory checks. No in-memory dedupe sets, no in-memory locks.
- **Events of the same thread are processed serially** (per-thread advisory lock, §5.2).
  Different threads run in parallel. Without this, concurrent `message`/`cancel` processing can
  lose a cancel (see §5.2 for the interleaving).
- **Consistent lock order: run row → job row.** Nobody may lock a job row and then lock a run row
  (deadlock with cancel). See §5.5.

---

## 3. Event format (our assumption — document in DECISIONS.md)

```json
{ "event_id": "e1", "type": "message", "thread_id": "t1", "user_id": "u1",
  "ts": "2026-11-28T10:00:00Z", "text": "move Priya's start date to 3 March" }

{ "event_id": "e2", "type": "approve", "thread_id": "t1", "user_id": "u2",
  "ts": "…", "target_id": "<proposal_id>" }
```
- `type`: `message | cancel | approve | reject`
- `approve` / `reject`: `target_id` = proposal id (the approve button in our posted message carries it).
- `cancel`: `target_id` = `event_id` of the message that started the run. This makes an early
  cancel work: if a cancel is processed before its message, the message later creates the run
  directly as `cancelled` (check `inbox_events` for a cancel targeting it).

---

## 4. Data model

```sql
CREATE TABLE inbox_events (
  event_id     text PRIMARY KEY,           -- dedupe (rule 2, 5)
  type         text NOT NULL,
  thread_id    text NOT NULL,
  target_id    text,
  payload      jsonb NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz,
  attempts     int NOT NULL DEFAULT 0,     -- poison-event protection (§5.2)
  last_error   text,
  dead_at      timestamptz                 -- set after MAX_EVENT_ATTEMPTS failures; never retried
);
CREATE INDEX inbox_unprocessed ON inbox_events (received_at)
  WHERE processed_at IS NULL AND dead_at IS NULL;

CREATE TABLE runs (
  id               uuid PRIMARY KEY,
  thread_id        text NOT NULL,
  request_event_id text NOT NULL UNIQUE,
  request_text     text NOT NULL,
  status           text NOT NULL,          -- running | proposed | cancelled | failed
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
-- Rule 3: at most one running run per thread, enforced by the DB
CREATE UNIQUE INDEX one_active_run ON runs (thread_id) WHERE status = 'running';

CREATE TABLE proposals (
  id               uuid PRIMARY KEY,
  run_id           uuid NOT NULL UNIQUE REFERENCES runs(id),
  thread_id        text NOT NULL,
  record_id        text NOT NULL,
  expected_version int  NOT NULL,
  change           jsonb NOT NULL,         -- immutable after insert (rule 1: "that exact proposal")
  status           text NOT NULL,          -- pending | approved | rejected | cancelled
  decided_by       text,
  decided_at       timestamptz
);

CREATE TABLE writes (
  id          uuid PRIMARY KEY,            -- used as Idempotency-Key towards Records API
  proposal_id uuid NOT NULL UNIQUE REFERENCES proposals(id),  -- rule 2: max one write per proposal
  status      text NOT NULL,               -- pending | applied | conflict | failed
  attempts    int  NOT NULL DEFAULT 0,
  last_error  text,
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
  id           bigserial PRIMARY KEY,
  kind         text NOT NULL,              -- run_agent | write_record | post_message
  payload      jsonb NOT NULL,
  run_id       uuid,                       -- for post_message: which run produced it (null = not run-bound)
  status       text NOT NULL DEFAULT 'pending',  -- pending | running | done | dead
  run_after    timestamptz NOT NULL DEFAULT now(),
  locked_until timestamptz,
  attempts     int NOT NULL DEFAULT 0,
  last_error   text
);
CREATE INDEX jobs_ready ON jobs (run_after) WHERE status IN ('pending', 'running');
```

---

## 5. Flows (transaction boundaries)

### 5.1 Ingest — `POST /events`
One statement: insert into `inbox_events` with `ON CONFLICT DO NOTHING`. Return 200. Duplicate
deliveries are absorbed here.

### 5.2 Process an inbox event — one transaction per event
`SELECT … FROM inbox_events WHERE processed_at IS NULL AND dead_at IS NULL … FOR UPDATE SKIP LOCKED LIMIT 1`,
then **`SELECT pg_advisory_xact_lock(hashtext(thread_id))`**, apply the state change below, enqueue
resulting jobs, set `processed_at` — **all in the same transaction**.

**Why the per-thread lock is required.** Without it, this interleaving loses a cancel (rule 4):
```
Worker A (message): checks inbox for a cancel targeting it → none yet
Chat:               cancel arrives, ingest commits
Worker B (cancel):  looks for the run → A has not committed → not visible → "nothing to do", processed
Worker A:           INSERT run 'running' → commit   ⇒ run is alive although it was cancelled
```
With the advisory lock, B waits for A's commit (then sees the run and cancels it), or A waits for B
(then sees the cancel row and creates the run as `cancelled`). The lock is transaction-scoped, so a
crash releases it automatically. Different threads are not blocked by each other.
There must be a test for exactly this interleaving (§8).

**Poison events.** The event's work runs inside `SAVEPOINT apply_event`. If it throws, roll back
to the savepoint only and record the failure in the same transaction (the event row stays locked,
so no other loop can claim it in between — recording after a full ROLLBACK lost increments).
Failed events are retried with backoff (`retry_after`, 50 ms doubling, capped at 2 s). After
`MAX_EVENT_ATTEMPTS` (default 5) set `dead_at` and log it; a dead event is never retried and does
not block the thread's other events.
**Exception: cancel events never die.** Dropping a cancel would break rule 4, so a cancel keeps
retrying (logged as `[ALERT]` past the limit).

**An acked cancel always wins (rule 4 holds from the moment the cancel is acked).** Processing is
asynchronous, so there is a window between acking a cancel and applying it (longer if it is
retrying). Closed by two checks against `inbox_events`, which holds the cancel from the ack on:
- `approve`: refused if any cancel for the proposal's request is in the inbox (processed or not).
  Even if a later approve is processed before the cancel, it cannot win.
- outbox dispatcher: run-bound posts are held (`run_after` pushed) while an unprocessed cancel for
  the run exists; when the cancel applies it deletes them, or — cancel too late — they go out.

- **message**
  - If a cancel targeting this event already exists → insert run as `cancelled`, no jobs.
  - Else `INSERT INTO runs … status='running' ON CONFLICT (thread_id) WHERE status='running' DO NOTHING`.
    - Inserted → enqueue `run_agent` + `post_message` ("Working on it…", bound to run).
    - Not inserted (thread busy) → enqueue `post_message` ("A request is already in progress…", run_id null).
- **cancel** (`target_id` = request event id)
  - Run `running` → **`cancelling`** if its agent job is already claimed (a stream may be running),
    else `cancelled` (pending agent job dropped). `cancelling` still occupies the thread
    (`one_active_run_v2` covers `running` + `cancelling`) but counts as cancelled for posts and
    approvals; the agent job moves it to `cancelled` only once the stream has ended (or lease-expiry
    recovery does). Without this, the thread was freed while the old stream was still running and a
    new request could start a second stream (rule 3) — found by the crash test under load.
  - Early cancel (message processed after its cancel): the message posts the thread-level
    "Request cancelled." confirmation, so every request gets an answer. Run `proposed` with proposal `pending` → run `cancelled`, proposal `cancelled`.
  - In the same transaction: `DELETE FROM jobs WHERE run_id=$1 AND kind='post_message' AND status='pending'`.
  - Proposal already approved → too late; reply "already approved" (decision to document).
  - Run not found yet → nothing to do; the message handler will see the cancel later (§3).
- **approve** (`target_id` = proposal id)
  - `SELECT … FROM proposals WHERE id=$1 FOR UPDATE`; must be `pending` **and
    `proposal.thread_id = event.thread_id`** (an approve from another thread carrying this id is
    ignored and logged).
  - Set `approved`, `decided_by`, insert `writes` row (`status='pending'`), enqueue `write_record`.
  - Not pending (duplicate, rejected, cancelled) → no-op (optionally reply). Unknown id → log + ignore.
- **reject** — same thread check as approve; proposal `pending` → `rejected`, enqueue
  `post_message` ("Rejected, nothing changed").

### 5.3 `run_agent` job
- Claim job (set `locked_until`), commit. Call the agent **outside** a transaction, heartbeat
  `locked_until` while streaming. Use an `AbortController`; abort if the run is no longer
  `running` (poll status during streaming).
- On result, one transaction:
  `UPDATE runs SET status='proposed' WHERE id=$1 AND status='running' RETURNING id`.
  - 0 rows (cancelled meanwhile) → discard result, post nothing.
  - 1 row → insert proposal (`pending`), enqueue `post_message` with the proposal + approve/reject buttons.
- **Self-fencing (rule 3):** the worker tracks when its lease was last confirmed (local monotonic
  time taken *before* the claim/heartbeat was sent). If it cannot renew the lease for 80% of
  `LEASE_MS` (DB unreachable, event-loop stall), it aborts the agent itself — before anyone can
  reclaim the job, fail the run and start a new run in the thread. Requires
  `HEARTBEAT_MS < 0.4 × LEASE_MS` and `CANCEL_POLL_MS < 0.2 × LEASE_MS` (checked at startup).
- Inside the result transaction the run is updated first and the job completed (fenced) last —
  lock order run → job.
- **Crash during the run:** the job lease expires and the job is reclaimed. If `attempts > 1`, do
  not restart the agent: mark the run `failed` (conditional update) and post "Something went wrong,
  please ask again". Simple and safe; document as a decision.

### 5.4 `write_record` job

**Correctness rests on `If-Match` (the record version) alone.** The brief only promises that
every record carries a version, so we do not depend on the Records API supporting idempotency keys.
Optimistic concurrency already gives at-most-once: once our write has been applied the version has
moved, so *every* retry with `If-Match: expected_version` gets 409 and cannot apply a second time.
`Idempotency-Key` is sent as an extra, optional safeguard; `last_write_key` is used only to tell the
user the right outcome (applied vs conflict), never to decide whether writing is safe.

1. `PUT /records/:id` with `If-Match: expected_version`, `Idempotency-Key: writes.id` (optional
   extra), body = proposal's `change`. Request timeout `RECORDS_TIMEOUT_MS`.
2. Outcomes:
   - 200 → applied.
   - 409 → `GET` the record: `last_write_key == writes.id` → applied (an earlier attempt landed);
     else → conflict (record changed since the proposal).
   - Timeout / network error → `GET` the record: key matches → applied; `version == expected_version`
     → write did not land, retry (same `If-Match`) with backoff; otherwise → conflict.
3. One transaction: update `writes.status` (conditional on `status='pending'`) + enqueue
   `post_message` ("Done ✅" / "Record changed since the proposal, not written").
4. Retries exhausted (`MAX_WRITE_ATTEMPTS`): we only retry when the outcome is uncertain, so the
   final status is **`unknown`** and the user is told "could not confirm whether it was applied;
   written at most once; check the record" — never "nothing was changed".
- `LEASE_MS > 2 × RECORDS_TIMEOUT_MS` (checked at startup): a write attempt (PUT + read-back) has
  no heartbeat and must fit in the lease. Overrunning would still be safe (If-Match).
- **Never retry a write without `If-Match: expected_version`.** That is the only form of retry allowed.
- Crash mid-write → job reclaimed → same logic runs again → still at most one write.
- **Known limitation (record in DECISIONS.md):** `last_write_key` only remembers the *latest*
  write. If our write lands and someone else writes before our `GET`, we report "conflict" although
  our change was applied. Rules still hold (at most one write, and it was approved); only the
  message to the user is wrong. A real fix needs a write history / audit endpoint on the Records API.

### 5.5 `post_message` job (outbox dispatcher)
- **`post_message` jobs are never claimed through the generic lease in §5.6.** They always stay
  `status='pending'` until sent, and are claimed only here. Reason: cancel deletes
  `WHERE status='pending'`; if the generic claim flipped a message to `running`, cancel would miss it
  and the message would be sent after the cancel (rule 4 broken).
- `BEGIN; SELECT … FROM jobs WHERE kind='post_message' AND status='pending' … FOR UPDATE SKIP LOCKED LIMIT 1;`
  if run-bound, read the run status with a **plain `SELECT` (no `FOR SHARE` / `FOR UPDATE`)** and
  skip (mark `done`, don't send) if `cancelled`; send HTTP to chat; mark `done`; `COMMIT`.
- The row lock is **deliberately held during the HTTP call**: a concurrent cancel's `DELETE` of
  pending messages blocks until the send finishes. So a message is either sent before the cancel
  commits or never (rule 4).
- **Lock order / deadlock:** cancel locks run → job. The dispatcher holds the job lock and must not
  take a lock on the run (a plain read is fine; it sees the last committed status). Locking the run
  here would deadlock with cancel.
- **HTTP timeout `CHAT_POST_TIMEOUT_MS` (default 2 s)** on the chat call, because a row lock and a
  pool connection are held for its duration. On timeout/error: roll back, then increment `attempts`
  / set `run_after` with backoff in a separate statement; after max attempts → `dead`.
- Pool sizing: **ingest uses its own small pg pool** (`INGEST_POOL_SIZE`, fail-fast connection
  timeout + statement timeout), so workers can never starve it (rule 5). The worker pool must be
  at least inbox + outbox + write concurrency + 1 (checked at startup).
- Post order within a thread is not guaranteed after a failed send: a retried post can be
  overtaken by a later one (e.g. the proposal before "Working on it…"). Accepted; document.
- Crash after sending but before commit → message may be sent twice (at-least-once posting).
  Send the job id as a message idempotency key; fake chat dedupes on it. Document as known behaviour.

### 5.6 Job leasing
- Applies to `run_agent` and `write_record` only (**not** `post_message`, see §5.5).
- Claim: `UPDATE jobs SET status='running', locked_until=now() + ($LEASE_MS * interval '1 millisecond'),
  attempts=attempts+1 WHERE id = (SELECT id FROM jobs WHERE kind IN ('run_agent','write_record')
  AND status IN ('pending','running') AND run_after<=now()
  AND (locked_until IS NULL OR locked_until < now()) ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING *`.
- Long jobs extend `locked_until` every `HEARTBEAT_MS` (heartbeat). Expired leases are reclaimed
  automatically → this is the restart recovery. Max attempts → `dead` + log.
- **Lease length is configurable** (`LEASE_MS`, default 30 s; `HEARTBEAT_MS`, default `LEASE_MS/3`).
  After a crash, recovery waits for the lease to expire, and the thread stays busy (rule 3) until
  then. Tests use short values (e.g. `LEASE_MS=2000`) so the crash test does not take minutes.
  We do not "reclaim everything on startup", because that is unsafe with several instances.

---

## 6. Fakes (`fakes/`)

All three can run in one Node process as three Express apps on separate ports.
For the agent stream use plain chunked responses (`res.write()` per chunk, `res.end()` with the final
JSON line), and detect client disconnect with `req.on('close')` to stop streaming. For the
"timeout after apply" chaos in Fake Records: apply the write, then never call `res.end()`
(the service's request timeout fires). State is in memory — fine, they are
separate processes from the service, so they survive service restarts.

### Fake Chat (port 4001)
- **Sender / scenario runner** (what `npm run fakes` runs): posts events to `POST /events`.
  Realistic misbehaviour: re-sends if no ack within 3 s, random duplicates, reordering, bursts.
  Measures ack latency.
- **Receiver:** `POST /threads/:id/messages` stores everything the service posts (dedupes on
  message idempotency key). Optional auto-human: on seeing a proposal, sends approve/reject with
  the `proposal_id` after a delay.
- `GET /threads/:id/messages` for assertions.

### Fake Agent (port 4002)
- `POST /runs` with `{ text }`. Regex-parses requests like "move Priya's start date to 3 March".
- Reads the current record from Fake Records to get `version`.
- Streams chunks for 5–30 s (configurable, short in tests), then returns
  `{ record_id, change: { start_date: "2027-03-03" }, expected_version }`.
- Stops when the client disconnects. Chaos knobs: error, stream cut mid-way.

### Fake Records API (port 4003)
- `GET /records/:id` → `{ data, version, last_write_key }`.
- `PUT /records/:id` with `If-Match` (required) + `Idempotency-Key` (optional):
  wrong version → 409; seen key → return previous result, no new write.
  Has a switch to **disable idempotency-key support** — tests run with it off to prove that
  `If-Match` alone keeps rule 2.
- Chaos: sometimes **applies then never responds** (timeout after apply); sometimes times out
  without applying; random latency.
- `GET /_log` → every applied write with its key. **Primary evidence in tests:** every write maps
  to an approved proposal; no proposal has more than one write.

### Observability contract used by the fakes (black-box invariant checks)
The scenario runner checks rules 1–5 **only from what the fakes observe**, never from our DB
(`fakes/invariants.ts`). For that the service sends three things a real integration would carry anyway:
- agent request includes `thread_id` → Fake Agent detects two concurrent streams in one thread (rule 3);
- every chat post has `reply_to` = the request's event id (threaded reply) → posts map to requests (rule 4);
- every Records write has `X-Change-Reference: <proposal_id>` (audit trail) → writes map to proposals (rules 1, 2).

### Scenarios (`fakes/scenarios.ts`)
`happy`, `duplicates`, `busy-thread`, `cancel-race`, `write-timeout`, `chaos` (all at once).
All accept `--seed` for reproducibility and end by checking invariants → `PASS` / `FAIL`.

---

## 7. Commands & config

- `npm start` — Postgres via docker-compose + service on :3000 (runs migrations on boot).
- `npm run fakes [-- --scenario=<name> --seed=<n>]` — fakes + scenario runner.
- `npm test` — all tests (own Postgres via Testcontainers or the compose DB).

| Env | Default |
|---|---|
| `DATABASE_URL` | `postgres://oneward:oneward@localhost:5433/oneward` |
| `PORT` | `3000` |
| `CHAT_URL` / `AGENT_URL` / `RECORDS_URL` | `http://localhost:4001` / `:4002` / `:4003` |
| `INBOX_CONCURRENCY` / `AGENT_CONCURRENCY` / `WRITE_CONCURRENCY` / `OUTBOX_CONCURRENCY` | `2` / `4` / `2` / `2` |
| `POLL_MS` | `100` (idle sleep of a worker loop) |
| `CANCEL_POLL_MS` | `500` (how often a streaming run checks for cancel) |
| `AGENT_TIMEOUT_MS` | `60000` |
| `MAX_WRITE_ATTEMPTS` / `MAX_POST_ATTEMPTS` | `10` / `10` |
| `LEASE_MS` / `HEARTBEAT_MS` | `30000` / `LEASE_MS/3` |
| `CHAT_POST_TIMEOUT_MS` | `2000` |
| `RECORDS_TIMEOUT_MS` | `5000` |
| `MAX_EVENT_ATTEMPTS` | `5` |
| `PG_POOL_SIZE` | `10` (worker pool) |
| `INGEST_POOL_SIZE` | `4` (separate pool for `POST /events`) |

### Project setup
The folder currently contains an **express-generator JavaScript skeleton** (`app.js`, `bin/`,
`routes/`, `views/`, `public/`, the old `package.json`/`package-lock.json`, `node_modules`). Remove it
and set up a clean TypeScript project (`tsconfig.json`, `tsx` for running, Vitest). `.idea/` and
`OnewardTask.iml` are IDE files — leave them, add them to `.gitignore`.

### Repository layout
```
src/
  app.ts             createApp(): Express app with POST /events
  server.ts          starts app + worker
  worker.ts          claim loop + dispatch
  handlers/          events.ts, agent.ts, write.ts, messages.ts
  recovery.ts
  db/schema.sql, db/index.ts
fakes/
  chat.ts  agent.ts  records.ts
  scenarios/
test/
docker-compose.yml
README.md  DECISIONS.md  PLAN.md
```
A README template already exists (English) — keep ports/commands in sync with it.

---

## 8. Tests (one file per rule + crash test)

| Rule | Test | What it does |
|---|---|---|
| 1 | `approval.test.ts` | No approve → no write. Approve of proposal A never writes proposal B. Rejected → no write. Approve with the right proposal id but from a **different thread** → no write. |
| 2 | `idempotency.test.ts` | Same approve delivered 10× (also concurrently) → exactly 1 entry in records `_log`. Write timeout-after-apply → still 1. Same, with **idempotency keys disabled in Fake Records** → still 1 (proves `If-Match` alone is enough). |
| 3 | `busy-thread.test.ts` | Burst of messages in one thread → one run, others get "in progress" reply. |
| 4 | `cancel.test.ts` | Cancel during stream → no proposal posted. Cancel then approve → no write. Cancel before message (out of order) → run never starts. **Concurrent message + cancel race** (§5.2 interleaving, forced with worker concurrency > 1 and a hook/delay between the cancel check and the insert) → run ends `cancelled`, nothing posted. **Cancel vs. in-flight `post_message`** → the message is either sent before the cancel commits or not at all; nothing after. |
| 5 | `ack.test.ts` | Ack latency < 3 s while agents stream for 30 s and under bursts. |
| 6 | `crash.test.ts` | Service as child process with short `LEASE_MS`; `SIGKILL` at random points (during agent stream, around write, around post); restart; re-run fakes; check invariants for rules 1–4 from `_log` and chat messages. |
| — | `poison.test.ts` | An event whose processing always throws ends `dead` after `MAX_EVENT_ATTEMPTS`, and later events in the same thread are still processed. |

Invariant checks over the Records `_log` and Fake Chat messages are the core proof, not just
per-test assertions.

---

## 9. Assumptions & decisions to record in DECISIONS.md

- A pending proposal does **not** block a new run in the thread (rule 3 is about the agent running).
- Anyone in the thread may approve (no auth in scope).
- Cancel targets the request message id; early cancels are honoured.
- Cancel after approval is too late; the thread is told.
- Crashed agent runs are failed, not restarted.
- Stale proposal (record version changed) → write refused, thread told; no automatic re-proposal.
- Chat posting is at-least-once (deduped by idempotency key); record writes are at-most-once.
- Rule 4 is defined from the moment the cancel is **acked**: after that, no post of the run is
  sent and its proposal cannot be approved. A post already in flight at that moment may still
  arrive (unavoidable).
- The "Request cancelled." confirmation is posted as a thread-level message (`run_id` null), not by
  the cancelled run; nothing bound to the cancelled run is posted after the cancel commits.
- Job fencing: `jobs.attempts` doubles as a lease token; completing a job is conditional on it, so a
  worker that lost its lease cannot commit results (zombie protection).
- Invalid events get 400 and are not stored (assumption: the chat does not retry 4xx).
- No separate broker; Postgres table = queue + outbox.
- Records API: correctness relies only on the version (`If-Match`); idempotency keys are an
  optional extra the brief does not promise.
- Approve/reject must come from the same thread as the proposal.
- Events of one thread are processed serially (advisory lock); threads are parallel.

### Known failures (for DECISIONS.md)
- **Wrong outcome message after a timed-out write:** if another writer touches the record before our
  read-back, we say "conflict" although our write landed (§5.4). Rules hold; the message is wrong.
- **DB unavailable → rule 5 cannot hold:** ingest returns 500, the chat retries. We prefer not acking
  over acking something we did not store.
- **Recovery delay:** after a crash, a run/write waits up to `LEASE_MS` before it is reclaimed; the
  thread stays busy meanwhile.
- **Chat posts are at-least-once:** a crash between sending and committing can duplicate a post
  (deduped by the fake via idempotency key; a real chat may not dedupe).
- **Dead events / jobs** are only logged; no alerting or replay tooling.

### 100× load (for DECISIONS.md)
The bottleneck is not the queue: it is the **agent** (5–30 s, LLM cost/limits), the **Records API**
rate limit, and **DB connections**. Plan: multiple service instances on the same Postgres
(already safe via `SKIP LOCKED`), global and per-tenant concurrency limits on agent runs,
rate limiting towards Records API, pgbouncer, pruning/partitioning `inbox_events` and `jobs`.
A broker (e.g. Kafka partitioned by `thread_id`) only when several systems must consume the same
events or Postgres becomes the limit — and the outbox stays either way. Kafka is not a natural job
queue (no per-message retry/delay, partition head-of-line blocking with 30 s work).

---

## 10. Instructions for the coding agent

- **Order of work:** project setup (remove JS skeleton) → schema + ingest → worker/leases → event
  handlers (with per-thread lock) → agent job → write job → outbox → fakes → rule tests → crash
  test → README/DECISIONS. No strict time box — do not cut tests to save time.
- Write the test for a rule before or together with its implementation.
- **Known AI pitfalls — do not do these:** acking after processing; in-memory dedupe / locks;
  blind retry of a write after timeout; holding a transaction open across agent or Records calls;
  read-then-write without a lock or conditional update; posting messages without checking run status;
  processing two events of the same thread in parallel; claiming `post_message` through the generic
  lease; locking a run row while holding a job row lock; relying on Records idempotency keys for
  correctness.
- When you are unsure about a race, explain the interleaving in a comment and add a test for it.
- The human keeps `AI_NOTES.md` with places where the AI was wrong and how it was caught (needed
  for DECISIONS.md). When a test you wrote fails because of your own mistake, say so plainly so it
  can be recorded.
