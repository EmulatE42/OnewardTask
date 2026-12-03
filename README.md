# Oneward take-home

A service between a chat platform, an AI agent and an HR system of record: a request in a chat
thread becomes a proposed change, a person approves or rejects it in the thread, and only
approved changes are written. Design and trade-offs: **[DECISIONS.md](DECISIONS.md)**.

## Requirements
- **Node.js 22.12+** (`.nvmrc` → `nvm use`)
- **Docker** running (Postgres 16 is started with docker compose)
- Free ports: **5433** (Postgres), **3000** (service), **4001–4003** (fakes)

## Quick start
```bash
npm install

# terminal 1 — the service (starts Postgres, migrates, listens on :3000)
npm start

# terminal 2 — the fakes against the running service, then a PASS/FAIL report per scenario
npm run fakes -- --fast        # ~1.5 min: agent streams 0.3–1.5 s
npm run fakes                  # several minutes: agent streams 5–30 s, as in the brief
```
Expected output ends with (numbers vary):
```
▶ chaos — all of it at once: 12 threads, bursts, duplicates, random decisions and cancels, flaky agent and Records API
  events=41 deliveries=52 maxAckMs=6 agentRuns=12 ... writes=5 posts=54  (23.6 s)
  PASS

ALL PASS
```
Each scenario checks rules 1–5 **only from what the fakes observed**: events and their ack times,
posts received by the chat, writes actually applied by the Records API, and agent streams per thread.

## Tests
```bash
npm test                       # starts Postgres if needed; ~1.5 min; uses a separate `oneward_test` DB
npx vitest run test/rule4-cancel.test.ts      # one file
CRASH_SEED=7 npx vitest run test/crash.test.ts # crash test with another random seed
```

| File | What it proves |
|---|---|
| `test/rule1-approval.test.ts` … `test/rule5-ack.test.ts` | one file per rule, against the real fakes over HTTP |
| `test/crash.test.ts` | rule 6: SIGKILLs the service (child process) at the worst moments and at random under load |
| `test/robustness.test.ts` | self-fencing on lease loss, cancels never dropped, poison events, honest write outcome |
| `test/flow.test.ts`, `test/ingest.test.ts` | end-to-end flows with in-memory stubs, ingest validation/dedupe |

## Other commands
```bash
npm run fakes -- --list                    # list scenarios
npm run fakes -- --scenario=cancel-race    # one scenario
npm run fakes -- --scenario=chaos --seed=7 # reproducible randomness
npm run fakes -- --serve                   # only run the fakes, e.g. to poke the service by hand
npm run typecheck
npm run db:down                            # stop Postgres
```

### Poking it by hand
With `npm start` in one terminal and `npm run fakes -- --serve --fast` in another (drop `--fast`
for the brief's 5–30 s agent), paste this block into a third — it is safe to run repeatedly:
```bash
RUN=$(date +%s); T="t-$RUN"     # fresh ids every time: a reused event_id is acked but ignored (dedupe)
post() { curl -s localhost:3000/events -H 'content-type: application/json' -d "$1"; echo; }

# 1. a request in thread $T
post '{"event_id":"m-'$RUN'","type":"message","thread_id":"'$T'","user_id":"alice","text":"move Priya'\''s start date to 3 March"}'

# 2. wait until the service has posted the proposal (the agent streams first)
until PROPOSAL=$(curl -s localhost:4001/threads/$T/messages | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const p=JSON.parse(s).find(x=>x.kind==="proposal");if(!p)process.exit(1);console.log(p.proposal.id)})'); do sleep 1; done
echo "proposal: $PROPOSAL"

# 3. approve exactly that proposal
post '{"event_id":"a-'$RUN'","type":"approve","thread_id":"'$T'","user_id":"bob","target_id":"'$PROPOSAL'"}'

# 4. what happened
sleep 2
curl -s localhost:4001/threads/$T/messages; echo   # working → proposal → approved → write_applied
curl -s localhost:4003/_log; echo                  # every write the Records API actually applied
```
Event format: `type` is `message | cancel | approve | reject`; `approve`/`reject` carry the proposal
id in `target_id`, `cancel` carries the `event_id` of the request message. An approve whose
`target_id` is not a proposal of that thread is ignored (rule 1); try a cancel instead of step 3 with
`post '{"event_id":"c-'$RUN'","type":"cancel","thread_id":"'$T'","user_id":"alice","target_id":"m-'$RUN'"}'`.

## Layout
```
src/app.ts               POST /events (ingest only) and /health
src/server.ts            starts ingest + worker loops
src/worker.ts            worker loops (inbox, agent jobs, write jobs, outbox)
src/handlers/            events.ts · agent.ts · write.ts · outbox.ts
src/jobs.ts              job queue: claim / lease / heartbeat / fencing
src/db/schema.sql        schema (applied on every boot, idempotent)
fakes/                   chat.ts · agent.ts · records.ts · invariants.ts · scenarios.ts · index.ts
test/                    see the table above
```

## Configuration
All settings are env vars with working defaults (see `src/config.ts`), e.g. `PORT`, `DATABASE_URL`,
`CHAT_URL` / `AGENT_URL` / `RECORDS_URL`, `LEASE_MS`, `AGENT_CONCURRENCY`.

## Troubleshooting
- **`port is already allocated` / `EADDRINUSE`** — something else uses 5433, 3000 or 4001–4003. Stop it,
  or change the host port in `docker-compose.yml` and set `DATABASE_URL` accordingly.
- **`service not reachable at http://localhost:3000`** from `npm run fakes` — start `npm start` first.
- **Docker errors on `npm start` / `npm test`** — make sure Docker Desktop is running.
- **Reset the database:** `docker compose down -v` (removes the volume), then `npm start`.
