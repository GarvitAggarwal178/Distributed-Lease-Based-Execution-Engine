// internal/grpcserver/server.go
//
// Thin gRPC adapter. This file's only job is translating between protobuf
// request/response types and the core lease.Service API.
//
// Design principle: no business logic here. Every method body is:
//   1. Unpack proto request fields
//   2. Call the core service
//   3. Pack response fields
//   4. Map errors to gRPC status codes
//
// If you find yourself adding a conditional here, it belongs in lease/service.go.

package grpcserver

import (
	"context"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/garvit/lease-primitive/internal/lease"
	"github.com/garvit/lease-primitive/internal/metrics"
	pb "github.com/garvit/lease-primitive/proto/leasepb"
)

// Server implements pb.LeaseServiceServer.
type Server struct {
	pb.UnimplementedLeaseServiceServer
	svc *lease.Service
}

// New creates a gRPC Server wrapping the given lease.Service.
func New(svc *lease.Service) *Server {
	return &Server{svc: svc}
}

func (s *Server) CheckAndHold(ctx context.Context, req *pb.CheckAndHoldRequest) (*pb.CheckAndHoldResponse, error) {
	if req.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if req.HolderID == "" {
		return nil, status.Error(codes.InvalidArgument, "holder_id is required")
	}

	ttl := time.Duration(req.TtlSeconds) * time.Second
	result, err := s.svc.CheckAndHold(ctx, req.IdempotencyKey, req.HolderID, ttl)
	if err != nil {
		recordGRPCError("CheckAndHold", codes.Internal)
		return nil, status.Errorf(codes.Internal, "CheckAndHold: %v", err)
	}

	metrics.GRPCRequestTotal.WithLabelValues("CheckAndHold", codes.OK.String()).Inc()
	return &pb.CheckAndHoldResponse{
		Acquired: result.Acquired,
		Status:   leaseStatusToProto(result.Status),
	}, nil
}

func (s *Server) Settle(ctx context.Context, req *pb.SettleRequest) (*pb.SettleResponse, error) {
	if req.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if req.HolderID == "" {
		return nil, status.Error(codes.InvalidArgument, "holder_id is required")
	}
	if len(req.ResultJson) == 0 {
		return nil, status.Error(codes.InvalidArgument, "result_json is required")
	}

	// Validate that result_json is actually valid JSON before handing it
	// to the service - reject malformed payloads at the transport boundary.
	if !json.Valid(req.ResultJson) {
		return nil, status.Error(codes.InvalidArgument, "result_json is not valid JSON")
	}

	// The service's Settle() accepts an interface{} and marshals it.
	// We pass the raw JSON bytes through as json.RawMessage so the service
	// doesn't double-marshal (it would produce a base64-encoded string).
	result, err := s.svc.Settle(ctx, req.IdempotencyKey, req.HolderID, json.RawMessage(req.ResultJson))
	if err != nil {
		recordGRPCError("Settle", codes.Internal)
		return nil, status.Errorf(codes.Internal, "Settle: %v", err)
	}

	metrics.GRPCRequestTotal.WithLabelValues("Settle", codes.OK.String()).Inc()
	return &pb.SettleResponse{Written: result.Written}, nil
}

func (s *Server) Cancel(ctx context.Context, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	if req.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if req.HolderID == "" {
		return nil, status.Error(codes.InvalidArgument, "holder_id is required")
	}

	if err := s.svc.Cancel(ctx, req.IdempotencyKey, req.HolderID); err != nil {
		recordGRPCError("Cancel", codes.Internal)
		return nil, status.Errorf(codes.Internal, "Cancel: %v", err)
	}

	metrics.GRPCRequestTotal.WithLabelValues("Cancel", codes.OK.String()).Inc()
	return &pb.CancelResponse{}, nil
}

func (s *Server) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	if req.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}

	st, resultJSON, err := s.svc.GetStatus(ctx, req.IdempotencyKey)
	if err != nil {
		recordGRPCError("GetStatus", codes.Internal)
		return nil, status.Errorf(codes.Internal, "GetStatus: %v", err)
	}

	metrics.GRPCRequestTotal.WithLabelValues("GetStatus", codes.OK.String()).Inc()
	return &pb.GetStatusResponse{
		Status:     leaseStatusToProto(st),
		ResultJson: resultJSON,
	}, nil
}

// leaseStatusToProto converts the core lease.Status string to the proto enum.
func leaseStatusToProto(s lease.Status) pb.KeyStatus {
	switch s {
	case lease.StatusFree:
		return pb.KeyStatus_KEY_STATUS_FREE
	case lease.StatusHeld:
		return pb.KeyStatus_KEY_STATUS_HELD
	case lease.StatusSettled:
		return pb.KeyStatus_KEY_STATUS_SETTLED
	case lease.StatusCancelled:
		return pb.KeyStatus_KEY_STATUS_CANCELLED
	default:
		return pb.KeyStatus_KEY_STATUS_UNSPECIFIED
	}
}

func recordGRPCError(method string, code codes.Code) {
	metrics.GRPCRequestTotal.WithLabelValues(method, code.String()).Inc()
}
