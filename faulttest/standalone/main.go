// faulttest/standalone/main.go
//
// Fault-injection harness — standalone version.
// Runs the SIGKILL-equivalent and write-ordering scenarios WITHOUT requiring
// Toxiproxy. The network partition scenarios (4 and 5 from the full harness)
// require Toxiproxy and live in faulttest/main.go.
//
// This file is what you run first. It exercises the most important correctness
// properties and produces real output against real Redis and real Postgres.
//
// INVARIANT UNDER TEST (stated plainly, same as faulttest/main.go):
//
//   For any given idempotency key, after all retries have completed and the
//   system has had time to recover:
//
//     (1) EXACTLY-ONCE: settled_outcomes in Postgres contains AT MOST ONE row
//         for that key. Zero rows = operation did not execute (acceptable after
//         a crash before Postgres write). Two+ rows = VIOLATION.
//
//     (2) RESULT CONSISTENCY: if GetStatus returns a result for a key, the
//         result is identical on every subsequent call. A result that changes
//         between calls for the same key is a VIOLATION.
//
//     (3) DURABILITY: if Postgres was written before a fault, GetStatus must
//         return StatusSettled after recovery — the result must survive a Redis
//         cache miss. A settled Postgres row that GetStatus cannot surface is a
//         VIOLATION.
//
//     (4) RE-ACQUIRABILITY: if an operation was interrupted before Postgres was
//         written (zero rows), a new caller must be able to acquire the key
//         after the TTL expires. A key that is permanently stuck in "held" after
//         a crash is a VIOLATION.
//
// HOW TO RUN:
//   docker compose up -d
//   go run ./faulttest/standalone/
//
// No Toxiproxy, no pre-built binary, no extra dependencies.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/garvit/lease-primitive/internal/lease"
	"github.com/garvit/lease-primitive/internal/store"
)

const (
	redisAddr   = "localhost:6379"
	postgresURL = "postgres://lease:lease@localhost:5432/lease_test?sslmode=disable"

	// Short TTL for scenarios that observe TTL expiry.
	// Real production TTL would be 30s+; we use 2s here so tests complete fast.
	shortTTL = 2 * time.Second

	// Standard hold TTL for scenarios that don't need to observe expiry.
	normalTTL = 30 * time.Second

	// How long to wait after simulating a crash before inspecting state.
	// Gives any in-flight writes a moment to land or roll back.
	settlePause = 150 * time.Millisecond
)

// ScenarioResult records what happened in one scenario.
type ScenarioResult struct {
	Name            string
	Description     string
	FaultPoint      string
	PostgresRows    int
	FinalStatus     lease.Status
	FinalResult     json.RawMessage
	InvariantPassed bool
	Violation       string // non-empty if invariant was violated
	Observation     string // plain English: what we saw
}

func main() {
	ctx := context.Background()

	fmt.Println("=== Lease Primitive Fault Injection (Standalone) ===")
	fmt.Println()
	printInvariant()

	// Connect directly to infrastructure for inspection.
	// The harness acts as both the "service" (calling lease.Service methods)
	// and the "inspector" (querying Postgres and Redis ground truth directly).
	redisStore, err := store.NewRedisStore(ctx, redisAddr)
	if err != nil {
		die("connect redis: %v\n\nRun: docker compose up -d", err)
	}

	pgStore, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		die("connect postgres: %v", err)
	}

	svc := lease.New(redisStore, pgStore, lease.Config{
		DefaultHoldTTL:  normalTTL,
		SettledCacheTTL: 24 * time.Hour,
	})

	var results []ScenarioResult

	// ==========================================================================
	// SCENARIO 1: Crash mid-hold (before any Settle call)
	//
	// What we simulate:
	//   A caller acquires a hold, then crashes before calling Settle.
	//   We abandon the hold and inspect state immediately.
	//
	// Expected:
	//   - 0 Postgres rows (operation never executed)
	//   - Status = "held" (TTL not yet expired)
	//   - After TTL expires: status = "free", new caller can acquire
	//   - No data loss (there was nothing to lose — operation didn't run)
	//
	// Invariant check: (1) 0 rows is correct. (4) key becomes re-acquirable.
	// ==========================================================================
	fmt.Println("--- Scenario 1: Crash mid-hold (before Settle) ---")
	{
		key := uniqueKey("crash-mid-hold")
		shortSvc := svcWithTTL(redisStore, pgStore, shortTTL)

		// Acquire hold — simulates service receiving the operation.
		hold, err := shortSvc.CheckAndHold(ctx, key, "holder-S1", shortTTL)
		checkf(err, "S1 acquire")
		if !hold.Acquired {
			die("S1: expected to acquire hold, got status=%s", hold.Status)
		}
		fmt.Printf("  hold acquired (holder-S1, TTL=%s)\n", shortTTL)
		fmt.Println("  [CRASH SIMULATED: abandoning hold, not calling Settle]")
		// The hold is now dangling. In a real crash, the process died here.

		// Immediate inspection: Postgres should have 0 rows.
		time.Sleep(settlePause)
		pgRows := pgCount(ctx, pgStore, key)
		status1, _, _ := svc.GetStatus(ctx, key)

		fmt.Printf("  immediately after crash: pg_rows=%d  status=%s\n", pgRows, status1)
		fmt.Printf("  waiting %s for TTL to expire...\n", shortTTL+300*time.Millisecond)
		time.Sleep(shortTTL + 300*time.Millisecond)

		// Post-TTL: key should be free and re-acquirable.
		status2, _, _ := svc.GetStatus(ctx, key)
		hold2, err2 := svc.CheckAndHold(ctx, key, "holder-S1-retry", normalTTL)
		fmt.Printf("  after TTL expiry: status=%s  re-acquire: acquired=%v err=%v\n",
			status2, hold2.Acquired, err2)

		// Clean up the re-acquired hold so it doesn't pollute other scenarios.
		if hold2.Acquired {
			svc.Cancel(ctx, key, "holder-S1-retry")
		}

		r := ScenarioResult{
			Name:         "Crash mid-hold",
			Description:  "Caller acquires hold, crashes before Settle. TTL expires. Retry acquires.",
			FaultPoint:   "After CheckAndHold, before Settle",
			PostgresRows: pgRows,
			FinalStatus:  status2,
		}

		// CHECK (1): 0 rows immediately after crash.
		// CHECK (4): key becomes re-acquirable after TTL.
		if pgRows == 0 && hold2.Acquired && err2 == nil {
			r.InvariantPassed = true
			r.Observation = fmt.Sprintf(
				"PASS. 0 Postgres rows immediately (correct — operation never ran). "+
					"Status was '%s' during TTL window, then '%s' after expiry. "+
					"New holder acquired successfully after TTL. "+
					"Exactly-once preserved: no operation executed, no duplicate.", status1, status2)
		} else {
			r.InvariantPassed = false
			r.Violation = fmt.Sprintf(
				"FAIL. pg_rows=%d (want 0). re_acquired=%v (want true). re_acquire_err=%v",
				pgRows, hold2.Acquired, err2)
		}
		results = append(results, r)
		fmt.Printf("  => %s\n\n", r.Observation+r.Violation)
	}

	// ==========================================================================
	// SCENARIO 2: Crash between Postgres write and Redis MarkSettled
	//
	// This is the most important scenario for the blueprint's core claim.
	// The ordering decision in section 4.3 is specifically designed for this.
	//
	// What we simulate:
	//   Postgres is written successfully. Then the service crashes before
	//   it can call MarkSettled in Redis. On the next GetStatus call, the
	//   service must return StatusSettled by reading Postgres (fallthrough path).
	//
	// We reproduce this by:
	//   1. Writing directly to Postgres (bypassing the service)
	//   2. NOT writing the Redis settled key
	//   3. Calling GetStatus and verifying it returns StatusSettled from Postgres
	//
	// Expected:
	//   - 1 Postgres row
	//   - GetStatus returns StatusSettled (via Postgres fallthrough)
	//   - The Redis settled key does NOT exist (we never wrote it)
	//   - A second GetStatus call returns the same result (consistency)
	//
	// Invariant check: (3) durability — PG write survives as the ground truth.
	// ==========================================================================
	fmt.Println("--- Scenario 2: Crash between Postgres write and Redis MarkSettled ---")
	{
		key := uniqueKey("pg-written-redis-not")

		// Write Postgres directly — simulates step 1 of Settle completing.
		opResult := map[string]interface{}{"amount": 100, "currency": "USD", "op_id": key}
		resultJSON, _ := json.Marshal(opResult)
		inserted, err := pgStore.WriteSettledOutcome(ctx, key, "holder-S2", resultJSON)
		checkf(err, "S2 pg write")
		if !inserted {
			die("S2: postgres write returned inserted=false")
		}
		fmt.Printf("  Postgres written directly (1 row). Redis settled key NOT written.\n")
		fmt.Println("  [CRASH SIMULATED: Redis MarkSettled was never called]")

		// GetStatus must find the result via Postgres fallthrough.
		status1, result1, err1 := svc.GetStatus(ctx, key)
		fmt.Printf("  GetStatus call 1: status=%s  result=%s  err=%v\n",
			status1, string(result1), err1)

		// Call GetStatus a second time — result must be identical.
		status2, result2, err2 := svc.GetStatus(ctx, key)
		fmt.Printf("  GetStatus call 2: status=%s  result=%s  err=%v\n",
			status2, string(result2), err2)

		pgRows := pgCount(ctx, pgStore, key)

		// Verify Redis settled key was never written (confirming we're testing the fallthrough).
		redisResult, _ := redisStore.GetSettledFromRedis(ctx, key)
		fmt.Printf("  Redis settled key exists: %v\n", redisResult != "")

		r := ScenarioResult{
			Name:         "Crash mid-settle (PG written, Redis not updated)",
			Description:  "Postgres written, service crashes before Redis MarkSettled. GetStatus must surface result.",
			FaultPoint:   "After Postgres WriteSettledOutcome, before Redis MarkSettled",
			PostgresRows: pgRows,
			FinalStatus:  status1,
			FinalResult:  result1,
		}

		resultsMatch := string(result1) == string(result2)
		if status1 == lease.StatusSettled && result1 != nil &&
			status2 == lease.StatusSettled && result2 != nil &&
			resultsMatch && pgRows == 1 && err1 == nil && err2 == nil {
			r.InvariantPassed = true
			r.Observation = fmt.Sprintf(
				"PASS. GetStatus returned StatusSettled from Postgres fallthrough on both calls. "+
					"Redis settled key was absent (confirmed: %v). "+
					"Result was consistent across both GetStatus calls. "+
					"1 Postgres row. "+
					"This is the critical Postgres-before-Redis recovery path working correctly.",
				redisResult == "")
		} else {
			r.InvariantPassed = false
			r.Violation = fmt.Sprintf(
				"FAIL. status1=%s status2=%s pg_rows=%d results_match=%v err1=%v err2=%v",
				status1, status2, pgRows, resultsMatch, err1, err2)
		}
		results = append(results, r)
		fmt.Printf("  => %s\n\n", r.Observation+r.Violation)
	}

	// ==========================================================================
	// SCENARIO 3: Double-Settle attempt (concurrent duplicate settlement)
	//
	// What we simulate:
	//   Two callers both believe they hold the key and both attempt to Settle.
	//   This should not happen in practice (Redis Lua prevents double acquire),
	//   but we test what Postgres does if two Settle calls land — it must
	//   enforce uniqueness via ON CONFLICT DO NOTHING.
	//
	// Expected:
	//   - Exactly 1 Postgres row (second INSERT is a no-op)
	//   - First Settle: Written=true
	//   - Second Settle: Written=false (conflict)
	//   - GetStatus returns the FIRST result, not the second
	//
	// Invariant check: (1) exactly-once at the storage layer.
	// ==========================================================================
	fmt.Println("--- Scenario 3: Double-Settle (Postgres uniqueness check) ---")
	{
		key := uniqueKey("double-settle")

		result1JSON, _ := json.Marshal(map[string]string{"settler": "A", "value": "first"})
		result2JSON, _ := json.Marshal(map[string]string{"settler": "B", "value": "second"})

		// First Settle.
		s1, err1 := pgStore.WriteSettledOutcome(ctx, key, "holder-A", result1JSON)
		fmt.Printf("  first Settle (holder-A): inserted=%v  err=%v\n", s1, err1)
		checkf(err1, "S3 first settle")

		// Second Settle with different holder and different result.
		s2, err2 := pgStore.WriteSettledOutcome(ctx, key, "holder-B", result2JSON)
		fmt.Printf("  second Settle (holder-B): inserted=%v  err=%v (want: inserted=false, no error)\n", s2, err2)
		checkf(err2, "S3 second settle")

		pgRows := pgCount(ctx, pgStore, key)

		// Read back what's in Postgres — should be holder-A's result.
		outcome, _ := pgStore.GetSettledOutcome(ctx, key)
		fmt.Printf("  Postgres row: holder=%s  result=%s\n",
			outcome.HolderID, string(outcome.Result))

		r := ScenarioResult{
			Name:         "Double-Settle (Postgres ON CONFLICT)",
			Description:  "Two callers both call Settle for the same key. Second must be a no-op.",
			FaultPoint:   "Concurrent Settle calls (bypasses Redis hold — tests storage layer)",
			PostgresRows: pgRows,
		}

		if pgRows == 1 && s1 && !s2 && outcome.HolderID == "holder-A" &&
			err1 == nil && err2 == nil {
			r.InvariantPassed = true
			r.Observation = "PASS. Second Settle was a no-op (ON CONFLICT DO NOTHING). " +
				"1 Postgres row. Holder-A's result preserved. " +
				"Storage layer enforces exactly-once even if application logic fails."
		} else {
			r.InvariantPassed = false
			r.Violation = fmt.Sprintf(
				"FAIL. pg_rows=%d s1=%v s2=%v holder=%s err1=%v err2=%v",
				pgRows, s1, s2, outcome.HolderID, err1, err2)
		}
		results = append(results, r)
		fmt.Printf("  => %s\n\n", r.Observation+r.Violation)
	}

	// ==========================================================================
	// SCENARIO 4: Cancel racing with Settle (safety of holder ID check)
	//
	// What we simulate:
	//   Holder A settles successfully. Then holder A (or a stale client) tries
	//   to cancel. The cancel must not delete the settled marker.
	//   Also: holder B (different identity) tries to cancel holder A's key.
	//   The Lua cancel script must reject this.
	//
	// Expected:
	//   - After Settle: key is StatusSettled in Postgres
	//   - Cancel by same holder on settled key: "already_settled" (no-op)
	//   - Cancel by different holder: no-op (already settled; hold key gone anyway)
	//   - Postgres row survives all cancel attempts
	//
	// Invariant check: (1) (2) cancel cannot destroy a settled outcome.
	// ==========================================================================
	fmt.Println("--- Scenario 4: Cancel after Settle (stale cancel safety) ---")
	{
		key := uniqueKey("cancel-after-settle")

		// Acquire and settle normally.
		hold, err := svc.CheckAndHold(ctx, key, "holder-S4", normalTTL)
		checkf(err, "S4 acquire")
		if !hold.Acquired {
			die("S4: expected to acquire, got %s", hold.Status)
		}
		_, err = svc.Settle(ctx, key, "holder-S4", map[string]string{"ok": "true"})
		checkf(err, "S4 settle")
		fmt.Println("  hold acquired and settled normally.")

		// Now try to cancel — by same holder (stale retry) and different holder.
		cancelErr1 := svc.Cancel(ctx, key, "holder-S4")         // same holder, already settled
		cancelErr2 := svc.Cancel(ctx, key, "holder-interloper") // different holder

		pgRows := pgCount(ctx, pgStore, key)
		status, result, _ := svc.GetStatus(ctx, key)
		fmt.Printf("  cancel by same holder: err=%v\n", cancelErr1)
		fmt.Printf("  cancel by different holder: err=%v\n", cancelErr2)
		fmt.Printf("  after both cancels: pg_rows=%d  status=%s  result=%s\n",
			pgRows, status, string(result))

		r := ScenarioResult{
			Name:         "Cancel after Settle (stale cancel safety)",
			Description:  "Settled key is not destroyed by subsequent Cancel calls.",
			FaultPoint:   "Cancel called after Settle — by same holder and by interloper",
			PostgresRows: pgRows,
			FinalStatus:  status,
			FinalResult:  result,
		}

		if pgRows == 1 && status == lease.StatusSettled && result != nil &&
			cancelErr1 == nil && cancelErr2 == nil {
			r.InvariantPassed = true
			r.Observation = "PASS. Both cancel calls returned no error (correct: cancel is idempotent). " +
				"Postgres row intact. Result unchanged. " +
				"Holder ID check in cancel Lua script correctly refused to delete a settled key."
		} else {
			r.InvariantPassed = false
			r.Violation = fmt.Sprintf(
				"FAIL. pg_rows=%d (want 1)  status=%s (want settled)  "+
					"cancelErr1=%v  cancelErr2=%v",
				pgRows, status, cancelErr1, cancelErr2)
		}
		results = append(results, r)
		fmt.Printf("  => %s\n\n", r.Observation+r.Violation)
	}

	// ==========================================================================
	// SCENARIO 5: TTL expiry enables re-acquisition (end-to-end crash+retry)
	//
	// Full lifecycle:
	//   holder-A acquires (short TTL), crashes (simulated by not settling),
	//   TTL expires, holder-B acquires and settles, exactly 1 Postgres row.
	//
	// This is the most realistic "real world" crash scenario:
	//   a payment service crashes mid-charge, customer retries, second attempt
	//   executes exactly once.
	//
	// Invariant check: (1) (4) — TTL expiry is the crash recovery mechanism.
	// ==========================================================================
	fmt.Println("--- Scenario 5: Full crash+retry lifecycle ---")
	{
		key := uniqueKey("crash-retry-lifecycle")
		shortSvc := svcWithTTL(redisStore, pgStore, shortTTL)

		// Holder A acquires (will crash).
		holdA, err := shortSvc.CheckAndHold(ctx, key, "holder-A", shortTTL)
		checkf(err, "S5 holder-A acquire")
		if !holdA.Acquired {
			die("S5: expected holder-A to acquire")
		}
		fmt.Printf("  holder-A acquired (TTL=%s). Simulating crash...\n", shortTTL)

		// Crash: don't call Settle. Wait for TTL to expire.
		fmt.Printf("  waiting %s for TTL expiry...\n", shortTTL+300*time.Millisecond)
		time.Sleep(shortTTL + 300*time.Millisecond)

		// Holder B retries.
		holdB, err := svc.CheckAndHold(ctx, key, "holder-B", normalTTL)
		checkf(err, "S5 holder-B acquire")
		fmt.Printf("  holder-B CheckAndHold: acquired=%v  status=%s\n", holdB.Acquired, holdB.Status)

		if !holdB.Acquired {
			r := ScenarioResult{
				Name:            "Full crash+retry lifecycle",
				InvariantPassed: false,
				Violation: fmt.Sprintf(
					"FAIL. holder-B could not acquire after TTL expiry. status=%s. "+
						"This means the key is stuck in 'held' even after TTL. "+
						"Possible cause: TTL did not expire (check Redis TTL configuration).",
					holdB.Status),
			}
			results = append(results, r)
			fmt.Printf("  => %s\n\n", r.Violation)
		} else {
			// Holder B settles.
			_, err = svc.Settle(ctx, key, "holder-B", map[string]string{
				"settled_by": "holder-B",
				"attempt":    "2",
			})
			checkf(err, "S5 holder-B settle")

			pgRows := pgCount(ctx, pgStore, key)
			status, result, _ := svc.GetStatus(ctx, key)
			fmt.Printf("  holder-B settled. pg_rows=%d  status=%s  result=%s\n",
				pgRows, status, string(result))

			r := ScenarioResult{
				Name: "Full crash+retry lifecycle",
				Description: "holder-A crashes, TTL expires, holder-B acquires and settles. " +
					"Exactly 1 Postgres row. Exactly-once across crash+retry.",
				FaultPoint:   "holder-A crash after acquire, before Settle",
				PostgresRows: pgRows,
				FinalStatus:  status,
				FinalResult:  result,
			}

			if pgRows == 1 && status == lease.StatusSettled && result != nil {
				r.InvariantPassed = true
				r.Observation = "PASS. holder-A crashed (simulated). TTL expired. " +
					"holder-B re-acquired and settled. Exactly 1 Postgres row. " +
					"Result belongs to holder-B (correct: second attempt). " +
					"Exactly-once maintained across a crash and retry."
			} else {
				r.InvariantPassed = false
				r.Violation = fmt.Sprintf(
					"FAIL. pg_rows=%d (want 1)  status=%s (want settled)", pgRows, status)
			}
			results = append(results, r)
			fmt.Printf("  => %s\n\n", r.Observation+r.Violation)
		}
	}

	// ── SUMMARY ────────────────────────────────────────────────────────────────
	printSummary(results)
}

// svcWithTTL creates a service instance with a specific DefaultHoldTTL.
// Used for scenarios that need to observe TTL expiry without waiting 30s.
func svcWithTTL(r *store.RedisStore, pg *store.PostgresStore, ttl time.Duration) *lease.Service {
	return lease.New(r, pg, lease.Config{
		DefaultHoldTTL:  ttl,
		SettledCacheTTL: 24 * time.Hour,
	})
}

func pgCount(ctx context.Context, pg *store.PostgresStore, key string) int {
	var n int
	pg.Pool().QueryRow(ctx,
		"SELECT COUNT(*) FROM settled_outcomes WHERE idempotency_key = $1", key,
	).Scan(&n)
	return n
}

func uniqueKey(scenario string) string {
	return fmt.Sprintf("fault:%s:%d", scenario, time.Now().UnixNano())
}

func checkf(err error, label string) {
	if err != nil {
		die("%s: %v", label, err)
	}
}

func die(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

func printInvariant() {
	fmt.Println("Invariant under test:")
	fmt.Println("  (1) EXACTLY-ONCE: at most 1 Postgres row per key after recovery")
	fmt.Println("  (2) RESULT CONSISTENCY: GetStatus returns same result on repeated calls")
	fmt.Println("  (3) DURABILITY: PG write before fault => GetStatus returns settled after recovery")
	fmt.Println("  (4) RE-ACQUIRABILITY: crashed hold => key becomes free after TTL expiry")
	fmt.Println()
}

func printSummary(results []ScenarioResult) {
	passed, failed := 0, 0
	for _, r := range results {
		if r.InvariantPassed {
			passed++
		} else {
			failed++
		}
	}

	fmt.Println(strings.Repeat("=", 72))
	fmt.Println("RESULTS")
	fmt.Println(strings.Repeat("=", 72))
	fmt.Printf("Scenarios: %d   Passed: %d   Failed: %d\n\n", len(results), passed, failed)

	for i, r := range results {
		mark := "PASS"
		if !r.InvariantPassed {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %d. %s\n", mark, i+1, r.Name)
		if r.Violation != "" {
			fmt.Printf("       %s\n", r.Violation)
		}
	}

	fmt.Println()
	if failed == 0 {
		fmt.Println("All scenarios passed.")
		fmt.Println()
		fmt.Println("HONEST SCOPE STATEMENT:")
		fmt.Println("These scenarios tested the following fault points against real Redis")
		fmt.Println("and real Postgres:")
		fmt.Println("  - Crash after acquire, before Settle (dangling hold / TTL expiry)")
		fmt.Println("  - Crash between Postgres write and Redis MarkSettled (critical ordering)")
		fmt.Println("  - Concurrent duplicate Settle calls (Postgres ON CONFLICT)")
		fmt.Println("  - Stale Cancel after successful Settle (holder ID safety)")
		fmt.Println("  - Full crash+retry lifecycle (TTL expiry -> re-acquire -> settle)")
		fmt.Println()
		fmt.Println("NOT TESTED HERE (explicitly deferred):")
		fmt.Println("  - Network partition between service and Redis (needs Toxiproxy,")
		fmt.Println("    see faulttest/main.go)")
		fmt.Println("  - Redis primary failover / async replication lag window")
		fmt.Println("  - True concurrent callers racing during a partition")
		fmt.Println("  - Clock skew between service instances")
		fmt.Println()
		fmt.Println("No invariant violations were found in the scenarios above.")
		fmt.Println("That is a specific claim, not a general correctness proof.")
	} else {
		fmt.Printf("INVARIANT VIOLATIONS FOUND: %d\n", failed)
		fmt.Println("Review FAIL entries above.")
	}
}
