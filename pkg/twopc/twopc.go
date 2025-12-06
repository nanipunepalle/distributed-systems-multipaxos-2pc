// // pkg/twopc/twopc.go
package twopc

// import (
// 	"context"
// 	"log"
// 	"sync"

// 	"google.golang.org/protobuf/types/known/emptypb"

// 	"github.com/nanipunepalle/2pc-nanipunepalle/api"
// 	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
// )

// type Config struct {
// 	NodeID  string
// 	ShardID uint32
// 	Replica *paxos.Replica
// 	// ShardKV *paxos.KVStore
// 	Logger *log.Logger
// }

// type txState struct {
// 	state api.TxState
// }

// // Participant is a stub Two-Phase Commit participant.
// type Participant struct {
// 	api.UnimplementedTwoPCParticipantServer

// 	nodeID  string
// 	shardID uint32
// 	replica *paxos.Replica
// 	// store   *paxos.KVStore
// 	logger *log.Logger

// 	mu  sync.Mutex
// 	txs map[string]*txState
// }

// func NewParticipant(cfg Config) *Participant {
// 	l := cfg.Logger
// 	if l == nil {
// 		l = log.Default()
// 	}
// 	p := &Participant{
// 		nodeID:  cfg.NodeID,
// 		shardID: cfg.ShardID,
// 		replica: cfg.Replica,
// 		// store:   cfg.ShardKV,
// 		logger: l,
// 		txs:    make(map[string]*txState),
// 	}
// 	p.logger.Printf("[2PC] NewParticipant node=%s shard=%d", cfg.NodeID, cfg.ShardID)
// 	return p
// }

// // -----------------------------
// // RPC IMPLEMENTATIONS (stubs)
// // -----------------------------

// // Phase 1: Prepare
// func (p *Participant) PrepareTx(ctx context.Context, req *api.PrepareTxReq) (*api.PrepareTxResp, error) {
// 	p.logger.Printf("[2PC] PrepareTx node=%s shard=%d tx_id=%s op=%+v",
// 		p.nodeID, p.shardID, req.TxId.Id, req.Op)

// 	p.mu.Lock()
// 	defer p.mu.Unlock()

// 	p.txs[req.TxId.Id] = &txState{state: api.TxState_TX_PREPARED}

// 	// No real locking / Paxos yet.
// 	return &api.PrepareTxResp{
// 		Ok: true,
// 	}, nil
// }

// // Phase 2: Commit
// func (p *Participant) CommitTx(ctx context.Context, req *api.CommitTxReq) (*emptypb.Empty, error) {
// 	p.logger.Printf("[2PC] CommitTx node=%s shard=%d tx_id=%s",
// 		p.nodeID, p.shardID, req.TxId.Id)

// 	p.mu.Lock()
// 	defer p.mu.Unlock()

// 	if st, ok := p.txs[req.TxId.Id]; ok {
// 		st.state = api.TxState_TX_COMMITTED
// 	}
// 	// You could apply actual changes here if you store the op per tx.
// 	return &emptypb.Empty{}, nil
// }

// // Phase 2: Abort
// func (p *Participant) AbortTx(ctx context.Context, req *api.AbortTxReq) (*emptypb.Empty, error) {
// 	p.logger.Printf("[2PC] AbortTx node=%s shard=%d tx_id=%s",
// 		p.nodeID, p.shardID, req.TxId.Id)

// 	p.mu.Lock()
// 	defer p.mu.Unlock()

// 	if st, ok := p.txs[req.TxId.Id]; ok {
// 		st.state = api.TxState_TX_ABORTED
// 	}
// 	return &emptypb.Empty{}, nil
// }

// // Status
// func (p *Participant) GetTxStatus(ctx context.Context, req *api.TxStatusReq) (*api.TxStatusResp, error) {
// 	p.mu.Lock()
// 	defer p.mu.Unlock()

// 	st, ok := p.txs[req.TxId.Id]
// 	if !ok {
// 		return &api.TxStatusResp{
// 			TxId:  req.TxId,
// 			State: api.TxState_TX_UNKNOWN,
// 		}, nil
// 	}
// 	return &api.TxStatusResp{
// 		TxId:  req.TxId,
// 		State: st.state,
// 	}, nil
// }
