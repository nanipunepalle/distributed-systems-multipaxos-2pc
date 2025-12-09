package paxos

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Gate manages silencing of replica RPCs (used during fault injection/testing).
type Gate struct{ silenced atomic.Bool }

func NewGate() *Gate               { return &Gate{} }
func (g *Gate) IsSilenced() bool   { return g.silenced.Load() }
func (g *Gate) SetSilenced(v bool) { g.silenced.Store(v) }

// Allowlist of control RPCs that must remain accessible when silenced.
var allowUnary = map[string]struct{}{
	"/api.PaxosReplica/SetSilence":     {},
	"/api.PaxosReplica/PrintLog":       {},
	"/api.PaxosReplica/PrintDB":        {},
	"/api.PaxosReplica/PrintStatus":    {},
	"/api.PaxosReplica/PrintView":      {},
	"/api.PaxosReplica/Reshard":        {},
	"/api.PaxosReplica/MoveAccountOut": {},
	"/api.PaxosReplica/MoveAccountIn":  {},
	"/api.PaxosReplica/ResetNode":      {}, // needed to reset state before tests
	"/api.BankService/Balance":         {}, // needed to get balance during reshard
}

// Unary interceptor blocks most RPCs when silenced, except allowlisted control calls.
func (g *Gate) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if g.IsSilenced() {
			if _, ok := allowUnary[info.FullMethod]; !ok {
				return nil, status.Error(codes.Unavailable, "node unavailable (silenced)")
			}
		}
		return handler(ctx, req)
	}
}

// Stream interceptor blocks all stream RPCs when silenced.
func (g *Gate) Stream() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if g.IsSilenced() {
			return status.Error(codes.Unavailable, "node unavailable (silenced)")
		}
		return handler(srv, ss)
	}
}
