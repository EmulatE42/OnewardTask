-- Schema per PLAN.md §4. Idempotent: applied on every boot.

CREATE TABLE IF NOT EXISTS inbox_events (
  event_id     text PRIMARY KEY,           -- dedupe of at-least-once delivery (rules 2, 5)
  type         text NOT NULL,
  thread_id    text NOT NULL,
  target_id    text,
  payload      jsonb NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz,
  attempts     int NOT NULL DEFAULT 0,     -- poison-event protection (§5.2)
  last_error   text,
  dead_at      timestamptz
);
CREATE INDEX IF NOT EXISTS inbox_unprocessed ON inbox_events (received_at)
  WHERE processed_at IS NULL AND dead_at IS NULL;
-- Early-cancel lookup (§3): "is there a cancel targeting this message?"
CREATE INDEX IF NOT EXISTS inbox_cancel_target ON inbox_events (target_id) WHERE type = 'cancel';

CREATE TABLE IF NOT EXISTS runs (
  id               uuid PRIMARY KEY,
  thread_id        text NOT NULL,
  request_event_id text NOT NULL UNIQUE,
  request_text     text NOT NULL,
  status           text NOT NULL CHECK (status IN ('running', 'proposed', 'cancelled', 'failed')),
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
-- Rule 3: at most one running run per thread, enforced by the DB.
CREATE UNIQUE INDEX IF NOT EXISTS one_active_run ON runs (thread_id) WHERE status = 'running';

CREATE TABLE IF NOT EXISTS proposals (
  id               uuid PRIMARY KEY,
  run_id           uuid NOT NULL UNIQUE REFERENCES runs(id),
  thread_id        text NOT NULL,
  record_id        text NOT NULL,
  expected_version int  NOT NULL,
  change           jsonb NOT NULL,         -- immutable after insert (rule 1: "that exact proposal")
  status           text NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'cancelled')),
  decided_by       text,
  decided_at       timestamptz
);

CREATE TABLE IF NOT EXISTS writes (
  id          uuid PRIMARY KEY,            -- sent as optional Idempotency-Key to Records API
  proposal_id uuid NOT NULL UNIQUE REFERENCES proposals(id),  -- rule 2: max one write per proposal
  status      text NOT NULL CHECK (status IN ('pending', 'applied', 'conflict', 'failed')),
  attempts    int  NOT NULL DEFAULT 0,
  last_error  text,
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs (
  id           bigserial PRIMARY KEY,
  kind         text NOT NULL CHECK (kind IN ('run_agent', 'write_record', 'post_message')),
  payload      jsonb NOT NULL,
  run_id       uuid,                       -- post_message: producing run (null = not run-bound)
  status       text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'done', 'dead')),
  run_after    timestamptz NOT NULL DEFAULT now(),
  locked_until timestamptz,
  attempts     int NOT NULL DEFAULT 0,
  last_error   text
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (run_after) WHERE status IN ('pending', 'running');
CREATE INDEX IF NOT EXISTS jobs_by_run ON jobs (run_id) WHERE kind = 'post_message' AND status = 'pending';
