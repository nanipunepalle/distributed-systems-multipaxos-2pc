// pkg/paxos/utils.go
package paxos

import (
	"context"
	"encoding/json"
	"fmt"

	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

// Peer address (best-effort) from gRPC context.
func leaderAddrFromCtx(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return ""
}

// Ballot ordering.
func ballotLess(a, b *api.Ballot) bool {
	if a.GetN() != b.GetN() {
		return a.GetN() < b.GetN()
	}
	return a.GetId() < b.GetId()
}
func ballotGE(a, b *api.Ballot) bool { return !ballotLess(a, b) }

// Marshal/unmarshal ClientReq as value bytes.
func marshalVal(req *api.ClientReq) ([]byte, error) { return proto.Marshal(req) }
func unmarshalVal(b []byte) (*api.ClientReq, error) {
	cr := new(api.ClientReq)
	if err := proto.Unmarshal(b, cr); err != nil {
		return nil, err
	}
	return cr, nil
}

// JSON helper (panic on error).
func mustJSON(v any) []byte {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	return b
}

// Majority quorum size for total replicas.
func quorumSize(total int) int { return total/2 + 1 }

// Human-readable ballot.
func fmtBallot(b *api.Ballot) string {
	if b == nil {
		return "<nil>"
	}
	return fmt.Sprintf("(%d,%s)", b.N, b.Id)
}

func cloneResp(m *api.ClientResp) *api.ClientResp { return proto.Clone(m).(*api.ClientResp) }
func fmtAny(v any) string                         { return fmt.Sprintf("%v", v) }

// Safe byte clone.
func clone(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
