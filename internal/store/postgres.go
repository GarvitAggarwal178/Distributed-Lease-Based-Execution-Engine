// internal/store/postgres.go
//
// Owns all Postgres interaction. The only table we write is settled_outcomes
// (see migrations/001_create_settled_outcomes.sql).
//
// This package deliberately has no knowledge of Redis — the write ordering
// (Postgres before Redis) is enforced at the call site in lease/service.go,
// not here. Keeping the layers separate makes the ordering decision explicit
// and easy to audit.

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SettledOutcome is what we read back from Postgres for GetStatus.
type SettledOutcome struct {
	IdempotencyKey string
	Result         []byte // raw JSONB bytes
	HolderID       string
}

// PostgresStore wraps a pgxpool connection pool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore connects and runs the schema migration.
func NewPostgresStore(ctx context.Context, connStr string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("postgres ping: %w", err)
	}

	s := &PostgresStore{pool: pool}
	if err := s.migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}

	return s, nil
}

// migrate runs the schema SQL inline.
// In production you'd use a proper migration tool (golang-migrate, goose, etc.)
// For a validation build, inline is fine and removes the dependency.
func (s *PostgresStore) migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS settled_outcomes (
			idempotency_key TEXT        PRIMARY KEY,
			result          JSONB       NOT NULL,
			holder_id       TEXT        NOT NULL,
			settled_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE INDEX IF NOT EXISTS idx_settled_outcomes_settled_at
			ON settled_outcomes (settled_at);
	`)
	return err
}

// WriteSettledOutcome inserts a settled outcome into Postgres.
//
// THIS MUST BE CALLED BEFORE MarkSettled IN REDIS.
//
// Why this ordering matters — read this before touching the call site:
//
//   Scenario A (Postgres first, then Redis):
//     - Postgres write succeeds. Redis update fails (crash, timeout, anything).
//     - Recovery: on next GetStatus call, we read from Postgres and repair Redis.
//     - The operation is durably recorded. No data is lost.
//
//   Scenario B (Redis first, then Postgres) — THE WRONG ORDER:
//     - Redis marks settled. Postgres write fails.
//     - Future GetStatus hits Redis fast path: returns "settled" with a result.
//     - But Postgres has no record. After Redis TTL expires, the settled marker
//       is gone. GetStatus now returns "not found." The operation is lost.
//     - Worse: a retry could re-execute the operation (e.g. charge a card twice).
//
// Postgres-before-Redis is the only ordering where a failure in the second
// step is safely recoverable from the first step's durable record.
//
// ON CONFLICT DO NOTHING: if a concurrent caller also made it past the Redis
// hold (shouldn't happen, but belt-and-suspenders), Postgres rejects the
// duplicate via PRIMARY KEY uniqueness. We treat a conflict as a "already
// settled by someone else" signal — not an error to propagate.
func (s *PostgresStore) WriteSettledOutcome(ctx context.Context, key string, holderID string, resultJSON []byte) (inserted bool, err error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO settled_outcomes (idempotency_key, result, holder_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, key, resultJSON, holderID)
	if err != nil {
		return false, fmt.Errorf("insert settled_outcome: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// GetSettledOutcome reads the durable record for a key. Returns nil, nil if
// not found (key was never settled, or was cancelled before settling).
func (s *PostgresStore) GetSettledOutcome(ctx context.Context, key string) (*SettledOutcome, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT idempotency_key, result, holder_id
		FROM settled_outcomes
		WHERE idempotency_key = $1
	`, key)

	var outcome SettledOutcome
	err := row.Scan(&outcome.IdempotencyKey, &outcome.Result, &outcome.HolderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan settled_outcome: %w", err)
	}
	return &outcome, nil
}

// Pool exposes the underlying pool for tests.
func (s *PostgresStore) Pool() *pgxpool.Pool {
	return s.pool
}
