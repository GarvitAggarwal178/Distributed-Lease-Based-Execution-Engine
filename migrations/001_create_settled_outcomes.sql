-- migrations/001_create_settled_outcomes.sql
--
-- This table is the durable source of truth for settled operations.
-- Redis is a fast-path cache; this is what survives restarts and failovers.
--
-- Design decisions worth knowing cold:
--
-- 1. idempotency_key is the PRIMARY KEY (not a separate SERIAL id).
--    We want Postgres-level uniqueness enforcement as a safety net —
--    even if the application layer has a bug and calls INSERT twice,
--    Postgres will reject the second one with a unique violation.
--
-- 2. We store result as JSONB, not TEXT.
--    Allows querying into the result payload later without application parsing.
--    Small cost, meaningful flexibility.
--
-- 3. settled_at uses TIMESTAMPTZ (timezone-aware), not TIMESTAMP.
--    Never store timestamps without timezone in distributed systems.
--    Clock skew between nodes is real; you want unambiguous UTC.

CREATE TABLE IF NOT EXISTS settled_outcomes (
    idempotency_key TEXT        PRIMARY KEY,
    result          JSONB       NOT NULL,
    holder_id       TEXT        NOT NULL,
    settled_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index on settled_at for time-range queries during debugging / audits.
-- Not needed for correctness, but you'll want it when reading Jepsen history logs.
CREATE INDEX IF NOT EXISTS idx_settled_outcomes_settled_at
    ON settled_outcomes (settled_at);
