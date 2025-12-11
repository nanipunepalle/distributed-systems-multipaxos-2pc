package paxos

import (
	"context"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/protobuf/types/known/emptypb"
)

// ReplicaAPI is what BankService needs from the Paxos layer.
type ReplicaAPI interface {
	api.PaxosReplicaServer

	ClientRequest(ctx context.Context, req *api.ClientReq) (*api.ClientResp, error)
	FetchCheckpoint(ctx context.Context, _ *emptypb.Empty) (*api.CheckpointMsg, error)

	Addr() string
	ShardID() uint32
}
