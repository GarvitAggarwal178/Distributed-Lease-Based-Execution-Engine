// internal/lease/service.go
//
// The primary API. Callers interact only with this package.
// Neither Redis nor Postgres details leak through this interface.
//
// The four operations:
//   CheckAndHold  - acquire a lease on an idempotency key
//   Settle        - mark the operation as done with a result
//   Cancel        - release the lease without settling
//   GetStatus     - read current state of a key

package lease

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/garvit/lease-primitive/internal/metrics"
	"github.com/garvit/lease-primitive/internal/store"
)

// Status represents the current state of an idempotency key.
type Status string

const (
	StatusFree      Status = "free"      // no hold, not settled
	StatusHeld      Status = "held"      // hold is active
	StatusSettled   Status = "settled"   // operation completed
	StatusCancelled Status = "cancelled" // hold released, operation not run
)

// HoldResult is returned from CheckAndHold.
type HoldResult struct {
	Acquired bool   // true if the caller now owns the hold
	Status   Status // current status of the key
}

// SettleResult is returned from Settle.
type SettleResult struct {
	Written bool // true if this call wrote the record (false = already settled by another)
}

// Config for the lease service.
type Config struct {
	// DefaultHoldTTL is how long a hold is valid before Redis auto-expires it.
	// Set this to p99_operation_latency + safety_margin.
	// Too short: lease expires while operation is running, allowing a second
	// caller to acquire it - breaking exactly-once.
	// Too long: crashed callers lock resources for longer than necessary.
	DefaultHoldTTL time.Duration

	// SettledCacheTTL is how long the settled marker lives in Redis.
	// This is just a read-performance cache; Postgres is ground truth.
	// 24 hours is a reasonable default for most idempotency use cases.
	SettledCacheTTL time.Duration
}

// DefaultConfig returns sensible defaults for local development.
// Production values must be calibrated from real p99 measurements (section 3, edge 2).
func DefaultConfig() Config {
	return Config{
		DefaultHoldTTL:  30 * time.Second,
		SettledCacheTTL: 24 * time.Hour,
	}
}

// Service is the main entry point for callers.
type Service struct {
	redis    *store.RedisStore
	postgres *store.PostgresStore
	cfg      Config
}

// New creates a Service. Both stores must already be connected.
func New(redis *store.RedisStore, postgres *store.PostgresStore, cfg Config) *Service {
	return &Service{
		redis:    redis,
		postgres: postgres,
		cfg:      cfg,
	}
}

// CheckAndHold attempts to acquire a hold on the given idempotency key.
//
// holderID should be a stable, unique caller identity, e.g. a UUID generated
// once per logical operation attempt and retried with the same value on retry.
// This allows Cancel to safely distinguish "my hold" from "someone else's hold."
//
// ttl overrides the default if non-zero. Use zero to take the service default.
//
// Callers that receive Acquired=false should either:
//   - If Status==StatusSettled: read the result from GetStatus and return it.
//   - If Status==StatusHeld: poll GetStatus and wait (the holder is working).
func (s *Service) CheckAndHold(ctx context.Context, key string, holderID string, ttl time.Duration) (HoldResult, error) {
	start := time.Now()
	defer func() {
		metrics.OperationDuration.WithLabelValues("CheckAndHold").Observe(time.Since(start).Seconds())
	}()

	if ttl == 0 {
		ttl = s.cfg.DefaultHoldTTL
	}
	ttlSeconds := int(ttl.Seconds())
	if ttlSeconds < 1 {
		ttlSeconds = 1
	}

	redisStatus, err := s.redis.CheckAndHold(ctx, key, ttlSeconds, holderID)
	if err != nil {
		return HoldResult{}, fmt.Errorf("CheckAndHold: %w", err)
	}

	switch redisStatus {
	case "acquired":
		metrics.CheckAndHoldTotal.WithLabelValues("acquired").Inc()
		// Increment in-flight gauge. Decremented in Settle() or Cancel().
		// If this gauge grows monotonically under load, callers are crashing
		// without calling Settle/Cancel - TTL expiry is the only cleanup.
		metrics.HoldsInFlight.Inc()
		return HoldResult{Acquired: true, Status: StatusHeld}, nil
	case "held":
		metrics.CheckAndHoldTotal.WithLabelValues("held").Inc()
		return HoldResult{Acquired: false, Status: StatusHeld}, nil
	case "settled":
		metrics.CheckAndHoldTotal.WithLabelValues("settled").Inc()
		return HoldResult{Acquired: false, Status: StatusSettled}, nil
	default:
		return HoldResult{}, fmt.Errorf("unexpected redis status: %q", redisStatus)
	}
}

// Settle marks the operation as successfully completed and durably stores the result.
//
// ORDERING: Postgres is written BEFORE Redis is marked settled.
// See the comment in internal/store/postgres.go WriteSettledOutcome() for the
// full reasoning. Short version: a Postgres write that succeeds but Redis update
// that fails is recoverable (retry); the reverse is not.
//
// result is any JSON-serializable value that represents the operation's output.
func (s *Service) Settle(ctx context.Context, key string, holderID string, result interface{}) (SettleResult, error) {
	start := time.Now()
	defer func() {
		metrics.OperationDuration.WithLabelValues("Settle").Observe(time.Since(start).Seconds())
	}()

	// Serialize result to JSON.
	resultJSON, err := json.Marshal(result)
	if err != nil {
		return SettleResult{}, fmt.Errorf("marshal result: %w", err)
	}

	// ===========================================================================
	// STEP 1 - WRITE TO POSTGRES FIRST.
	//
	// This is the ordering decision from section 4.3 of the blueprint. Do not
	// swap these two steps without understanding the failure modes - see the
	// comment block in WriteSettledOutcome() for the full analysis.
	// ===========================================================================
	inserted, err := s.postgres.WriteSettledOutcome(ctx, key, holderID, resultJSON)
	if err != nil {
		return SettleResult{}, fmt.Errorf("Settle postgres write: %w", err)
	}

	// ===========================================================================
	// STEP 2 - MARK SETTLED IN REDIS (fast-path cache only).
	//
	// If this fails, Postgres already has the record. On next GetStatus, the
	// caller will miss the Redis cache and read from Postgres - correct behavior.
	// ===========================================================================
	settledTTL := int(s.cfg.SettledCacheTTL.Seconds())
	_, redisErr := s.redis.MarkSettled(ctx, key, holderID, string(resultJSON), settledTTL)
	if redisErr != nil {
		// Redis update failed but Postgres is written. Operation is settled.
		// In production: emit a metric here (redis_settle_cache_miss_total).
	}

	// Decrement in-flight gauge regardless of Redis outcome - the hold is done.
	metrics.HoldsInFlight.Dec()
	metrics.SettleTotal.Inc()

	return SettleResult{Written: inserted}, nil
}

// Cancel releases a hold without settling.
//
// This is safe to call concurrently with an in-flight Settle on the same key -
// the Lua cancel script checks that the hold belongs to holderID before deleting.
// If Settle already landed in Postgres, Cancel is a no-op on the Redis side.
//
// After Cancel, the key is free for another caller to acquire via CheckAndHold.
func (s *Service) Cancel(ctx context.Context, key string, holderID string) error {
	start := time.Now()
	defer func() {
		metrics.OperationDuration.WithLabelValues("Cancel").Observe(time.Since(start).Seconds())
	}()

	cancelStatus, err := s.redis.Cancel(ctx, key, holderID)
	if err != nil {
		return fmt.Errorf("Cancel: %w", err)
	}

	switch cancelStatus {
	case "cancelled":
		// We held it and released it cleanly.
		metrics.HoldsInFlight.Dec()
		return nil
	case "not_holder":
		// Another caller holds this key now. Our hold expired. Not an error.
		// Do NOT decrement HoldsInFlight - we didn't hold it at this point
		// (TTL expiry already cleaned it up, which increments LeaseExpiryTotal
		// separately - see the TTL expiry tracking note below).
		return nil
	case "not_held":
		// Hold already expired or never acquired.
		return nil
	case "already_settled":
		// Settle landed before Cancel. No-op.
		return nil
	default:
		return fmt.Errorf("unexpected cancel status: %q", cancelStatus)
	}
}

// RecordLeaseExpiry is called by the load test / monitoring when a hold is
// observed to have expired via TTL rather than via explicit Settle/Cancel.
// The service itself can't detect TTL expiry in real time (Redis doesn't
// push expiry events to us synchronously) - this metric is populated from
// observed behavior in the load test harness.
func (s *Service) RecordLeaseExpiry() {
	metrics.LeaseExpiryTotal.Inc()
	// Also decrement in-flight, since the hold is gone.
	metrics.HoldsInFlight.Dec()
}

// GetStatus returns the current state of a key and the settled result if available.
// Read order: Redis fast path -> Postgres ground truth -> live Redis hold check.
//
// This is the read-repair path: if Postgres has a record but Redis doesn't
// (because the MarkSettled call in Settle failed), we return settled=true from
// Postgres. We do NOT proactively repair Redis here to keep GetStatus read-only.
func (s *Service) GetStatus(ctx context.Context, key string) (Status, json.RawMessage, error) {
	start := time.Now()
	defer func() {
		metrics.OperationDuration.WithLabelValues("GetStatus").Observe(time.Since(start).Seconds())
	}()

	// 1. Check Redis settled cache (fast path - avoids Postgres round-trip).
	cachedResult, err := s.redis.GetSettledFromRedis(ctx, key)
	if err != nil {
		return "", nil, fmt.Errorf("GetStatus redis settled: %w", err)
	}
	if cachedResult != "" {
		return StatusSettled, json.RawMessage(cachedResult), nil
	}

	// 2. Check Postgres (ground truth - catches cases where Redis cache expired).
	outcome, err := s.postgres.GetSettledOutcome(ctx, key)
	if err != nil {
		return "", nil, fmt.Errorf("GetStatus postgres: %w", err)
	}
	if outcome != nil {
		return StatusSettled, json.RawMessage(outcome.Result), nil
	}

	// 3. Check if hold is currently active in Redis.
	held, err := s.redis.IsHeld(ctx, key)
	if err != nil {
		return "", nil, fmt.Errorf("GetStatus redis held: %w", err)
	}
	if held {
		return StatusHeld, nil, nil
	}

	// Not settled, not held - key is free.
	return StatusFree, nil, nil
}
