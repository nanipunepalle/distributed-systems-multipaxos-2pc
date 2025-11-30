// pkg/paxos/paxos.go
package paxos

// import (
// 	"context"
// 	"log"
// 	"sync"

// 	"google.golang.org/protobuf/types/known/emptypb"

// 	"github.com/nanipunepalle/2pc-nanipunepalle/api"
// )

// type Peer struct {
// 	NodeID string `json:"node_id"`
// 	Addr   string `json:"addr"`
// }

// type Config struct {
// 	NodeID   string
// 	Addr     string
// 	Peers    []Peer
// 	ShardID  uint32
// 	IsLeader bool
// 	ShardMap interface{}
// }

// // KVStore is a super simple in-memory store for balances.
// type KVStore struct {
// 	mu       sync.RWMutex
// 	balances map[string]int64
// }

// func NewKVStore() *KVStore {
// 	return &KVStore{
// 		balances: make(map[string]int64),
// 	}
// }

// func (s *KVStore) Get(account string) int64 {
// 	s.mu.RLock()
// 	defer s.mu.RUnlock()
// 	return s.balances[account]
// }

// func (s *KVStore) Add(account string, delta int64) int64 {
// 	s.mu.Lock()
// 	defer s.mu.Unlock()
// 	s.balances[account] += delta
// 	return s.balances[account]
// }

// func (s *KVStore) Set(account string, value int64) {
// 	s.mu.Lock()
// 	defer s.mu.Unlock()
// 	s.balances[account] = value
// }

// // Replica is a stub “Paxos replica” that just operates on a local KVStore.
// type Replica struct {
// 	api.UnimplementedPaxosReplicaServer

// 	cfg     Config
// 	logger  *log.Logger
// 	store   *KVStore
// 	nodeID  string
// 	addr    string
// 	shardID uint32
// }

// func NewReplica(cfg Config) (*Replica, error) {
// 	r := &Replica{
// 		cfg:     cfg,
// 		logger:  log.Default(),
// 		store:   NewKVStore(),
// 		nodeID:  cfg.NodeID,
// 		addr:    cfg.Addr,
// 		shardID: cfg.ShardID,
// 	}
// 	r.logger.Printf("[PAXOS] NewReplica node=%s addr=%s shard=%d leader=%v",
// 		cfg.NodeID, cfg.Addr, cfg.ShardID, cfg.IsLeader)
// 	return r, nil
// }

// // State exposes the underlying KV store for shard / 2PC logic.
// func (r *Replica) State() *KVStore {
// 	return r.store
// }

// // -----------------------------
// // RPC IMPLEMENTATIONS (stubs)
// // -----------------------------

// // ClientRequest: interpret tx and update local balances (single-node).
// func (r *Replica) ClientRequest(ctx context.Context, req *api.ClientReq) (*api.ClientResp, error) {
// 	r.logger.Printf("[PAXOS] ClientRequest client=%s tau=%d tx=%+v",
// 		req.ClientId, req.Tau, req.Tx)

// 	tx := req.Tx
// 	// very naive: debit sender, credit receiver
// 	if tx.Sender != "" {
// 		r.store.Add(tx.Sender, int64(-tx.Amount))
// 	}
// 	if tx.Receiver != "" {
// 		r.store.Add(tx.Receiver, int64(tx.Amount))
// 	}

// 	return &api.ClientResp{
// 		ClientId:   req.ClientId,
// 		Tau:        req.Tau,
// 		Ok:         true,
// 		Res:        "applied locally (no real Paxos yet)",
// 		LeaderAddr: r.addr,
// 	}, nil
// }

// func (r *Replica) Prepare(ctx context.Context, req *api.PromiseReq) (*api.PromiseResp, error) {
// 	r.logger.Printf("[PAXOS] Prepare stub node=%s ballot=%+v", r.nodeID, req.B)
// 	return &api.PromiseResp{Ok: true, B: req.B}, nil
// }

// func (r *Replica) Accept(ctx context.Context, req *api.AcceptReq) (*api.AcceptedResp, error) {
// 	r.logger.Printf("[PAXOS] Accept stub node=%s s=%d ballot=%+v", r.nodeID, req.S, req.B)
// 	return &api.AcceptedResp{Ok: true, B: req.B, From: r.nodeID}, nil
// }

// func (r *Replica) Commit(ctx context.Context, req *api.CommitReq) (*emptypb.Empty, error) {
// 	r.logger.Printf("[PAXOS] Commit stub node=%s s=%d", r.nodeID, req.S)
// 	return &emptypb.Empty{}, nil
// }

// func (r *Replica) NewView(ctx context.Context, req *api.NewViewReq) (*api.NewViewResp, error) {
// 	r.logger.Printf("[PAXOS] NewView stub node=%s ballot=%+v", r.nodeID, req.B)
// 	return &api.NewViewResp{Ok: true}, nil
// }

// func (r *Replica) FetchLeader(ctx context.Context, _ *emptypb.Empty) (*api.FetchLeaderResult, error) {
// 	// for now, every node pretends it's the leader at its addr
// 	return &api.FetchLeaderResult{LeaderAddr: r.addr}, nil
// }

// func (r *Replica) SetSilence(ctx context.Context, req *api.SilenceReq) (*emptypb.Empty, error) {
// 	r.logger.Printf("[PAXOS] SetSilence stub node=%s enable=%v", r.nodeID, req.Enable)
// 	return &emptypb.Empty{}, nil
// }

// func (r *Replica) PrintLog(ctx context.Context, _ *emptypb.Empty) (*api.LogDump, error) {
// 	// no real log; return empty
// 	return &api.LogDump{}, nil
// }

// func (r *Replica) PrintDB(ctx context.Context, _ *emptypb.Empty) (*api.DBDump, error) {
// 	r.logger.Printf("[PAXOS] PrintDB node=%s", r.nodeID)
// 	r.store.mu.RLock()
// 	defer r.store.mu.RUnlock()

// 	out := &api.DBDump{}
// 	for acc, bal := range r.store.balances {
// 		out.Pairs = append(out.Pairs, &api.DBPair{
// 			Account: acc,
// 			Balance: bal,
// 		})
// 	}
// 	return out, nil
// }

// func (r *Replica) PrintStatus(ctx context.Context, _ *api.SeqQuery) (*api.StatusDump, error) {
// 	return &api.StatusDump{}, nil
// }

// func (r *Replica) PrintView(ctx context.Context, _ *emptypb.Empty) (*api.ViewDump, error) {
// 	return &api.ViewDump{}, nil
// }

// func (r *Replica) Checkpoint(ctx context.Context, _ *api.CheckpointMsg) (*api.CheckpointResp, error) {
// 	return &api.CheckpointResp{Ok: true}, nil
// }

// func (r *Replica) FetchCheckpoint(ctx context.Context, _ *emptypb.Empty) (*api.CheckpointMsg, error) {
// 	return &api.CheckpointMsg{}, nil
// }
