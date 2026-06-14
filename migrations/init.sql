-- Async Job Performance Lab - schema
-- Safe to run multiple times (idempotent) so it can be executed on every
-- container startup as part of the "automatic database migration / seeding"
-- requirement.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Main job lifecycle tracking table. Every export request, regardless of
-- pathway (CRON or QUEUE), gets a row here.
CREATE TABLE IF NOT EXISTS jobs (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  type          VARCHAR(10)  NOT NULL CHECK (type IN ('CRON', 'QUEUE')),
  priority      INT          NOT NULL DEFAULT 10,
  status        VARCHAR(10)  NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'ACTIVE', 'DONE', 'FAILED')),
  submitted_at  BIGINT       NOT NULL,
  started_at    BIGINT,
  completed_at  BIGINT,
  worker_id     VARCHAR(100),
  attempts      INT          NOT NULL DEFAULT 0,
  user_id       VARCHAR(100)
);

CREATE INDEX IF NOT EXISTS idx_jobs_type_status ON jobs (type, status);
CREATE INDEX IF NOT EXISTS idx_jobs_submitted_at ON jobs (submitted_at);

-- Execution log used to prove that no CRON job was ever processed more than
-- once when advisory locking is enabled (Requirement 6).
CREATE TABLE IF NOT EXISTS execution_logs (
  id          SERIAL PRIMARY KEY,
  job_id      UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
  worker_id   VARCHAR(100) NOT NULL,
  executed_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_execution_logs_job_id ON execution_logs (job_id);
