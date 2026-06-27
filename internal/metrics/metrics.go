// internal/metrics/metrics.go
//
// All Prometheus metric definitions live here. The lease service and gRPC
// server import this package to record observations — they never create
// metrics inline, so there's no risk of duplicate registration panics.
//
// Metrics map to the JD's "systems data analysis" requirement and to §4.6
// of the blueprint. Each metric is documented with what it measures and why.

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// HoldsInFlight tracks how many holds are currently active.
	// Incremented on "acquired", decremented on Settle or Cancel.
	// Sudden spike → callers are holding but not settling (crash? slow op?).
	// Near-zero plateau → TTL expiry is doing cleanup instead of Settle.
	HoldsInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "lease_holds_in_flight",
		Help: "Number of holds currently active (acquired but not yet settled or cancelled).",
	})

	// SettleTotal counts successful Settle calls.
	// Use rate() in Grafana to get settles/sec. Compare against
	// CheckAndHoldTotal{result="acquired"} to see how many holds
	// complete vs expire.
	SettleTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lease_settle_total",
		Help: "Total number of successful Settle calls.",
	})

	// LeaseExpiryTotal counts holds that expired via TTL rather than
	// being explicitly settled or cancelled. This is the "TTL miscalibration"
	// signal from §3 edge 2: if this is non-zero under normal load, your
	// DefaultHoldTTL is shorter than your actual p99 operation latency.
	LeaseExpiryTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lease_expiry_total",
		Help: "Total holds that expired via TTL rather than explicit Settle/Cancel.",
	})

	// CheckAndHoldTotal counts all CheckAndHold calls, labelled by outcome.
	// Labels: result = "acquired" | "held" | "settled"
	// "acquired" rate ≈ new operation starts.
	// "held" rate ≈ retry/contention rate — callers blocked waiting.
	// "settled" rate ≈ fast-path returns (operation already done).
	CheckAndHoldTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lease_check_and_hold_total",
		Help: "Total CheckAndHold calls by result.",
	}, []string{"result"})

	// OperationDuration measures end-to-end latency of each RPC, labelled
	// by method. Buckets are tuned for sub-10ms operations (Redis+Postgres
	// round-trips in the same datacenter). Adjust buckets if your infra
	// has higher baseline latency.
	//
	// Use histogram_quantile(0.99, ...) in Grafana for p99.
	// Use histogram_quantile(0.50, ...) for p50 (median).
	//
	// The p99-under-hot-key-contention story is specifically what you're
	// looking for in the load test (§4.6): as concurrent goroutines pile
	// up on the same key, p99 rises because Redis serialises Lua scripts
	// per-primary, so each caller queues behind the others.
	OperationDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "lease_operation_duration_seconds",
		Help: "Latency of lease service operations (CheckAndHold, Settle, Cancel, GetStatus).",
		Buckets: []float64{
			0.0001, // 0.1ms
			0.0005, // 0.5ms
			0.001,  // 1ms
			0.002,  // 2ms
			0.005,  // 5ms
			0.010,  // 10ms
			0.025,  // 25ms
			0.050,  // 50ms
			0.100,  // 100ms
			0.250,  // 250ms
		},
	}, []string{"method"})

	// RetryTotal counts how many times a caller received "held" and retried.
	// This is instrumented in the load test harness, not in the service itself,
	// because the service doesn't know whether a "held" response will be retried.
	// High retry rate → contention is high, or TTL is too long (callers wait).
	RetryTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lease_retry_total",
		Help: "Total retries by clients that received 'held' and tried again.",
	})

	// GRPCRequestTotal counts gRPC requests by method and status code.
	// Useful for SLO tracking: error rate = requests{code!="OK"} / requests_total.
	GRPCRequestTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lease_grpc_requests_total",
		Help: "Total gRPC requests by method and status code.",
	}, []string{"method", "code"})
)
