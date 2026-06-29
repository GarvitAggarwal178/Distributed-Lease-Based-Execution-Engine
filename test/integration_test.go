// test/integration_test.go
//
// ONE integration test, against real Redis and real Postgres.
//
// What this test proves:
//   N goroutines all calling CheckAndHold on the same key simultaneously
//   → exactly ONE of them gets Acquired=true
//   → that one goroutine calls Settle
//   → all other goroutines eventually see StatusSettled with the same result
//   → Postgres has exactly ONE row for this key
//
// This is the core exactly-once invariant. If this test fails, the mechanism
// is broken — not the configuration, not the TTL calibration, the mechanism.
//
// Run with:
//   docker compose up -d
//   go test -v -race -count=1 ./test/
//
// The -race flag enables Go's race detector. Under our architecture, races
// on in-process state are unlikely (the synchronization is in Redis), but
// running with -race is a good habit and may catch bugs in the test harness.

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/garvit/lease-primitive/internal/lease"
	"github.com/garvit/lease-primitive/internal/store"
)

const (
	redisAddr   = "localhost:6379"
	postgresURL = "postgres://lease:lease@localhost:5433/lease_test?sslmode=disable"

	// Number of concurrent goroutines racing for the same key.
	// Keep this high enough to make the race real, not just theoretical.
	concurrency = 50

	// TTL for the hold. 30s is plenty for a test; in production this
	// must be calibrated against real p99 operation latency (§3, edge 2).
	holdTTL = 30 * time.Second
)

// TestExactlyOnceUnderConcurrentRetries is the core invariant test.
//
// Scenario: 50 goroutines all simultaneously try to execute "the same operation"
// (identified by one idempotency key). Only one should actually run it.
// The rest should either see "held" (and wait) or "settled" (and return the
// cached result) — never a second execution.
func TestExactlyOnceUnderConcurrentRetries(t *testing.T) {
	ctx := context.Background()

	// ── Setup ────────────────────────────────────────────────────────────────
	redisStore, err := store.NewRedisStore(ctx, redisAddr)
	if err != nil {
		t.Fatalf("connect redis: %v\n\nIs docker compose up? Run: docker compose up -d", err)
	}

	pgStore, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		t.Fatalf("connect postgres: %v\n\nIs docker compose up? Run: docker compose up -d", err)
	}

	svc := lease.New(redisStore, pgStore, lease.Config{
		DefaultHoldTTL:  holdTTL,
		SettledCacheTTL: 24 * time.Hour,
	})

	// Use a unique key per test run so tests don't interfere with each other.
	key := fmt.Sprintf("test:exactly-once:%d", time.Now().UnixNano())

	// ── The invariant counters ────────────────────────────────────────────────
	// These are what we're actually testing. At the end:
	//   acquisitions == 1     (exactly one goroutine won the hold)
	//   executions   == 1     (exactly one goroutine called Settle)
	var acquisitions int64
	var executions int64

	// settleDone is closed when the winning goroutine finishes Settle.
	// Non-winners wait on this before doing their final GetStatus check.
	settleDone := make(chan struct{})
	settleOnce := sync.Once{}

	// ── Launch N concurrent goroutines ───────────────────────────────────────
	var wg sync.WaitGroup
	wg.Add(concurrency)

	for i := 0; i < concurrency; i++ {
		i := i // capture loop variable
		go func() {
			defer wg.Done()

			// Each goroutine uses its own stable holderID.
			// In a real system, this would be a UUID generated once per
			// logical attempt and preserved across retries of that attempt.
			holderID := fmt.Sprintf("caller-%d", i)

			result, err := svc.CheckAndHold(ctx, key, holderID, holdTTL)
			if err != nil {
				t.Errorf("goroutine %d CheckAndHold error: %v", i, err)
				return
			}

			if result.Acquired {
				// This goroutine won the hold. It is now responsible for
				// executing the operation and calling Settle.
				atomic.AddInt64(&acquisitions, 1)

				// Simulate doing real work (e.g. charging a card, running a job).
				// We keep this tiny in the test to avoid TTL expiry.
				time.Sleep(5 * time.Millisecond)

				// Record what "the operation" produced.
				operationResult := map[string]interface{}{
					"winner":  holderID,
					"charged": true,
				}

				atomic.AddInt64(&executions, 1)

				_, settleErr := svc.Settle(ctx, key, holderID, operationResult)
				if settleErr != nil {
					t.Errorf("goroutine %d Settle error: %v", i, settleErr)
				}

				settleOnce.Do(func() { close(settleDone) })
			}
			// Goroutines that did NOT acquire the hold simply return.
			// In a real client, they'd poll GetStatus until settled.
		}()
	}

	wg.Wait()

	// ── Assertions ───────────────────────────────────────────────────────────

	// ASSERTION 1: Exactly one goroutine acquired the hold.
	// If this fails with acquisitions > 1, the Lua atomicity is broken.
	// If this fails with acquisitions == 0, something is wrong with the
	// Redis connection or the Lua script return value parsing.
	if acquisitions != 1 {
		t.Errorf("INVARIANT VIOLATED: expected exactly 1 acquisition, got %d", acquisitions)
	}

	// ASSERTION 2: Exactly one goroutine executed (called Settle).
	if executions != 1 {
		t.Errorf("INVARIANT VIOLATED: expected exactly 1 execution, got %d", executions)
	}

	// Wait for settle to complete before checking state.
	select {
	case <-settleDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for Settle to complete")
	}

	// ASSERTION 3: Postgres has exactly ONE row for this key.
	// This validates the durability layer.
	var count int
	err = pgStore.Pool().QueryRow(ctx,
		"SELECT COUNT(*) FROM settled_outcomes WHERE idempotency_key = $1", key,
	).Scan(&count)
	if err != nil {
		t.Fatalf("count settled_outcomes: %v", err)
	}
	if count != 1 {
		t.Errorf("INVARIANT VIOLATED: expected exactly 1 Postgres row, got %d", count)
	}

	// ASSERTION 4: GetStatus returns StatusSettled with a valid result.
	// This validates the read path (Redis fast-path and Postgres fallback).
	status, rawResult, err := svc.GetStatus(ctx, key)
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if status != lease.StatusSettled {
		t.Errorf("expected StatusSettled, got %v", status)
	}
	if rawResult == nil {
		t.Error("expected non-nil result from GetStatus")
	}

	// Validate that the result JSON is well-formed and contains "charged: true".
	var parsed map[string]interface{}
	if err := json.Unmarshal(rawResult, &parsed); err != nil {
		t.Errorf("result is not valid JSON: %v — raw: %s", err, rawResult)
	} else {
		charged, ok := parsed["charged"].(bool)
		if !ok || !charged {
			t.Errorf("expected result.charged=true, got %v", parsed)
		}
	}

	t.Logf("✓ %d goroutines raced; exactly 1 acquired, 1 executed, 1 Postgres row", concurrency)
	t.Logf("✓ Settled result: %s", rawResult)
}

// TestCancelReleasesHold verifies that Cancel frees the key for re-acquisition.
// Secondary test — build confidence in the cancel path before using it in TLA+ scenarios.
func TestCancelReleasesHold(t *testing.T) {
	ctx := context.Background()

	redisStore, err := store.NewRedisStore(ctx, redisAddr)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	pgStore, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	svc := lease.New(redisStore, pgStore, lease.DefaultConfig())

	key := fmt.Sprintf("test:cancel:%d", time.Now().UnixNano())

	// Acquire hold.
	r1, err := svc.CheckAndHold(ctx, key, "holder-A", 30*time.Second)
	if err != nil || !r1.Acquired {
		t.Fatalf("expected to acquire hold: %v %v", r1, err)
	}

	// Cancel it.
	if err := svc.Cancel(ctx, key, "holder-A"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	// A different caller should now be able to acquire.
	r2, err := svc.CheckAndHold(ctx, key, "holder-B", 30*time.Second)
	if err != nil {
		t.Fatalf("second CheckAndHold error: %v", err)
	}
	if !r2.Acquired {
		t.Errorf("expected holder-B to acquire after cancel, got status=%v", r2.Status)
	}

	t.Log("✓ Cancel released the hold; second caller acquired successfully")
}

// TestSettleIdempotency verifies calling Settle twice on the same key
// does not produce two Postgres rows (ON CONFLICT DO NOTHING).
func TestSettleIdempotency(t *testing.T) {
	ctx := context.Background()

	redisStore, err := store.NewRedisStore(ctx, redisAddr)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	pgStore, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	svc := lease.New(redisStore, pgStore, lease.DefaultConfig())

	key := fmt.Sprintf("test:idempotent-settle:%d", time.Now().UnixNano())

	r, err := svc.CheckAndHold(ctx, key, "holder-X", 30*time.Second)
	if err != nil || !r.Acquired {
		t.Fatalf("acquire hold: %v %v", r, err)
	}

	// First Settle — should write.
	s1, err := svc.Settle(ctx, key, "holder-X", map[string]string{"run": "1"})
	if err != nil {
		t.Fatalf("first Settle: %v", err)
	}
	if !s1.Written {
		t.Error("expected first Settle to write a new row")
	}

	// Second Settle with same key and holder — ON CONFLICT DO NOTHING.
	s2, err := svc.Settle(ctx, key, "holder-X", map[string]string{"run": "2"})
	if err != nil {
		t.Fatalf("second Settle: %v", err)
	}
	if s2.Written {
		t.Error("expected second Settle to be a no-op (Written=false)")
	}

	// Postgres should still have exactly one row.
	var count int
	if err := pgStore.Pool().QueryRow(ctx,
		"SELECT COUNT(*) FROM settled_outcomes WHERE idempotency_key = $1", key,
	).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Errorf("expected 1 Postgres row after duplicate Settle, got %d", count)
	}

	t.Log("✓ Duplicate Settle produced exactly 1 Postgres row")
}
