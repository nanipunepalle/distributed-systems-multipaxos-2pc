// pkg/shard/shard.go
package shard

import (
	"fmt"
	"strconv"
)

// Default configuration (can be overridden via SetShardConfig)
var (
	numShards        = 3
	totalAccounts    = 9000
	accountsPerShard int
)

func init() {
	accountsPerShard = totalAccounts / numShards
}

// SetShardConfig sets the global shard configuration
func SetShardConfig(shards, accounts int) {
	numShards = shards
	totalAccounts = accounts
	accountsPerShard = totalAccounts / numShards
}

// NumShards returns the current number of shards
func NumShards() int {
	return numShards
}

// TotalAccounts returns the total number of accounts
func TotalAccounts() int {
	return totalAccounts
}

// ShardRange returns the account range for a given shard (1-indexed)
func ShardRange(shardID int) (start, end int) {
	if shardID < 1 || shardID > numShards {
		return 0, 0
	}
	start = (shardID-1)*accountsPerShard + 1
	end = shardID * accountsPerShard
	if shardID == numShards {
		// Last shard gets any remaining accounts
		end = totalAccounts
	}
	return start, end
}

// // -----------------------------
// // Shard mapping
// // -----------------------------

type NodeInfo struct {
	NodeID        string `json:"node_id"`
	ClusterID     string `json:"cluster_id"`
	ShardID       uint32 `json:"shard_id"`
	Addr          string `json:"addr"`
	InitialLeader bool   `json:"initial_leader"`
}

type Mapping struct {
	nodes []NodeInfo
}

// // Now accept []NodeInfo directly (not an anonymous struct slice)
func NewMappingFromConfig(ns []NodeInfo) *Mapping {
	return &Mapping{nodes: ns}
}

func (m *Mapping) DebugString() string {
	return fmt.Sprintf("%+v", m.nodes)
}

// // ShardForAccount: placeholder hash (assign by first letter).

func (m *Mapping) LeaderAddr(shardID uint32) (string, bool) {
	for _, n := range m.nodes {
		if n.ShardID == shardID && n.InitialLeader {
			return n.Addr, true
		}
	}
	return "", false
}

// Used by coordinator; you can also inline this logic.
func (m *Mapping) ShardForAccount(acc string) uint32 {
	id, err := strconv.Atoi(acc)
	if err != nil || id < 1 || id > totalAccounts {
		return 0
	}
	// Dynamic shard calculation based on account ID
	shard := ((id - 1) / accountsPerShard) + 1
	if shard > numShards {
		shard = numShards
	}
	return uint32(shard)
}

// ShardForAccountStatic is a standalone version not tied to Mapping
func ShardForAccountStatic(acc string) uint32 {
	id, err := strconv.Atoi(acc)
	if err != nil || id < 1 || id > totalAccounts {
		return 0
	}
	shard := ((id - 1) / accountsPerShard) + 1
	if shard > numShards {
		shard = numShards
	}
	return uint32(shard)
}

// // -----------------------------
// // Bank service
// // -----------------------------

// type BankConfig struct {
// 	NodeID      string
// 	ShardID     uint32
// 	Replica     *paxos.Replica
// 	ShardMap    *Mapping
// 	Participant *twopc.Participant
// 	Logger      *log.Logger
// }

// type BankService struct {
// 	api.UnimplementedBankServiceServer

// 	nodeID      string
// 	shardID     uint32
// 	replica     *paxos.Replica
// 	shardMap    *Mapping
// 	participant *twopc.Participant
// 	logger      *log.Logger
// }

// func NewBankService(cfg BankConfig) *BankService {
// 	l := cfg.Logger
// 	if l == nil {
// 		l = log.Default()
// 	}
// 	l.Printf("[BANK] NewBankService node=%s shard=%d", cfg.NodeID, cfg.ShardID)
// 	return &BankService{
// 		nodeID:      cfg.NodeID,
// 		shardID:     cfg.ShardID,
// 		replica:     cfg.Replica,
// 		shardMap:    cfg.ShardMap,
// 		participant: cfg.Participant,
// 		logger:      l,
// 	}
// }

// // Balance: read directly from replica's KV store (no 2PC).
// func (b *BankService) Balance(ctx context.Context, req *api.BalanceReq) (*api.BalanceResp, error) {
// 	b.logger.Printf("[BANK] Balance req node=%s acc=%s", b.nodeID, req.Account)
// 	store := b.replica.State()
// 	bal := store.Get(req.Account)

// 	return &api.BalanceResp{
// 		Ok:         true,
// 		Balance:    bal,
// 		LeaderAddr: "", // you can fill this if you add leader logic
// 	}, nil
// }

// // Transfer: for now, always treat as single-shard and use replica.State directly.
// // Later, you decide: intra-shard → Paxos only, cross-shard → 2PC.
// func (b *BankService) Transfer(ctx context.Context, req *api.TransferReq) (*api.TransferResp, error) {
// 	b.logger.Printf("[BANK] Transfer req node=%s client=%s tau=%d %s->%s amt=%d",
// 		b.nodeID, req.ClientId, req.Tau, req.Sender, req.Receiver, req.Amount)

// 	store := b.replica.State()
// 	// naive local update for now
// 	store.Add(req.Sender, int64(-req.Amount))
// 	store.Add(req.Receiver, int64(req.Amount))

// 	// later: if shards differ, call b.participant as coordinator

// 	return &api.TransferResp{
// 		Ok:              true,
// 		TxId:            fmt.Sprintf("%s:%d", req.ClientId, req.Tau),
// 		CoordinatorAddr: "", // fill with leader/coordinator when you add that logic
// 	}, nil
// }
