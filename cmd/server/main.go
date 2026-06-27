// cmd/server/main.go
//
// Wires all components and starts:
//   - gRPC server on :50051 (LeaseService)
//   - HTTP server on :2112 (Prometheus /metrics endpoint)
//
// Environment variables:
//   REDIS_ADDR      Redis address (default: localhost:6379)
//   POSTGRES_URL    Postgres DSN  (default: postgres://lease:lease@localhost:5432/lease_test?sslmode=disable)
//   GRPC_PORT       gRPC listen port (default: 50051)
//   METRICS_PORT    Prometheus HTTP port (default: 2112)

package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"

	"github.com/garvit/lease-primitive/internal/grpcserver"
	"github.com/garvit/lease-primitive/internal/lease"
	"github.com/garvit/lease-primitive/internal/store"
	pb "github.com/garvit/lease-primitive/proto/leasepb"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	postgresURL := envOr("POSTGRES_URL", "postgres://lease:lease@localhost:5433/lease_test?sslmode=disable")
	grpcPort := envOr("GRPC_PORT", "50051")
	metricsPort := envOr("METRICS_PORT", "2112")

	// Connect stores.
	log.Printf("connecting redis  %s", redisAddr)
	redisStore, err := store.NewRedisStore(ctx, redisAddr)
	if err != nil {
		log.Fatalf("redis: %v", err)
	}

	log.Printf("connecting postgres")
	pgStore, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}

	// Build core service.
	svc := lease.New(redisStore, pgStore, lease.DefaultConfig())

	// Start Prometheus HTTP server.
	// curl localhost:2112/metrics will show all lease_* metrics.
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, "ok")
		})
		addr := ":" + metricsPort
		log.Printf("prometheus metrics  http://localhost%s/metrics", addr)
		if err := http.ListenAndServe(addr, mux); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v", err)
		}
	}()

	// Start gRPC server.
	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("listen gRPC port %s: %v", grpcPort, err)
	}

	grpcSrv := grpc.NewServer()
	pb.RegisterLeaseServiceServer(grpcSrv, grpcserver.New(svc))

	go func() {
		<-ctx.Done()
		log.Println("shutting down gRPC server")
		grpcSrv.GracefulStop()
	}()

	log.Printf("gRPC server listening  :%s", grpcPort)
	if err := grpcSrv.Serve(lis); err != nil {
		log.Fatalf("gRPC serve: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
