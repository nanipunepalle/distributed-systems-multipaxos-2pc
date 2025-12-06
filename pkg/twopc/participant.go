// pkg/twopc/participant.go
package twopc

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"google.golang.org/protobuf/types/known/emptypb"
)

type Config struct {
	NodeID  string
	ShardID uint32

	Replica *paxos.Replica
	Logger  *log.Logger
}

// Per-tx state for GetTxStatus / debugging.
type txState struct {
	op    *api.TxOp
	state api.TxState
}

type Participant struct {
	api.UnimplementedTwoPCParticipantServer

	nodeID  string
	shardID uint32
	replica *paxos.Replica
	logger  *log.Logger

	mu       sync.Mutex
	txStates map[string]*txState // key = tx_id.id
}

func NewParticipant(cfg Config) *Participant {
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &Participant{
		nodeID:   cfg.NodeID,
		shardID:  cfg.ShardID,
		replica:  cfg.Replica,
		logger:   cfg.Logger,
		txStates: make(map[string]*txState),
	}
}

// ------------------------------
// 2PC RPCs
// ------------------------------

// Phase 1: Prepare
// This runs Paxos consensus to replicate the prepare decision across the cluster.
func (p *Participant) PrepareTx(
	ctx context.Context,
	req *api.PrepareTxReq,
) (*api.PrepareTxResp, error) {

	txID := req.GetTxId().GetId()
	op := req.GetOp()

	p.logger.Printf("[2PC][%s] PrepareTx id=%s (%s -> %s amt=%d)",
		p.nodeID, txID, op.GetSender(), op.GetReceiver(), op.GetAmount())

	// Run Paxos consensus for the prepare phase.
	// This ensures all replicas in this cluster execute the prepare.
	err := p.replica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     txID,
		Sender:   op.GetSender(),
		Receiver: op.GetReceiver(),
		Amount:   int64(op.GetAmount()),
		Phase:    paxos.TwoPCPhasePrepare,
	})
	if err != nil {
		p.logger.Printf("[2PC][%s] PrepareTx FAILED: %v", p.nodeID, err)
		return &api.PrepareTxResp{
			Ok:  false,
			Err: fmt.Sprintf("prepare failed: %v", err),
		}, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.txStates[txID] = &txState{
		op:    op,
		state: api.TxState_TX_PREPARED,
	}

	return &api.PrepareTxResp{Ok: true}, nil
}

// Phase 2: Commit
// This runs Paxos consensus to replicate the commit decision across the cluster.
func (p *Participant) CommitTx(
	ctx context.Context,
	req *api.CommitTxReq,
) (*emptypb.Empty, error) {

	txID := req.GetTxId().GetId()
	p.logger.Printf("[2PC][%s] CommitTx id=%s", p.nodeID, txID)

	// Get the transaction details from our stored state.
	p.mu.Lock()
	st, ok := p.txStates[txID]
	var sender, receiver string
	var amount int64
	if ok && st.op != nil {
		sender = st.op.GetSender()
		receiver = st.op.GetReceiver()
		amount = int64(st.op.GetAmount())
	}
	p.mu.Unlock()

	// Run Paxos consensus for the commit phase.
	if err := p.replica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     txID,
		Sender:   sender,
		Receiver: receiver,
		Amount:   amount,
		Phase:    paxos.TwoPCPhaseCommit,
	}); err != nil {
		p.logger.Printf("[2PC][%s] CommitTx FAILED: %v", p.nodeID, err)
		// Spec just says rpc returns Empty; we surface failures by log / retry.
	}

	p.mu.Lock()
	if st, ok := p.txStates[txID]; ok {
		st.state = api.TxState_TX_COMMITTED
	}
	p.mu.Unlock()

	return &emptypb.Empty{}, nil
}

// Phase 2: Abort
// This runs Paxos consensus to replicate the abort decision across the cluster.
func (p *Participant) AbortTx(
	ctx context.Context,
	req *api.AbortTxReq,
) (*emptypb.Empty, error) {

	txID := req.GetTxId().GetId()
	p.logger.Printf("[2PC][%s] AbortTx id=%s", p.nodeID, txID)

	// Get the transaction details from our stored state.
	p.mu.Lock()
	st, ok := p.txStates[txID]
	var sender, receiver string
	var amount int64
	if ok && st.op != nil {
		sender = st.op.GetSender()
		receiver = st.op.GetReceiver()
		amount = int64(st.op.GetAmount())
	}
	p.mu.Unlock()

	// Run Paxos consensus for the abort phase.
	if err := p.replica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     txID,
		Sender:   sender,
		Receiver: receiver,
		Amount:   amount,
		Phase:    paxos.TwoPCPhaseAbort,
	}); err != nil {
		p.logger.Printf("[2PC][%s] AbortTx FAILED: %v", p.nodeID, err)
	}

	p.mu.Lock()
	if st, ok := p.txStates[txID]; ok {
		st.state = api.TxState_TX_ABORTED
	}
	p.mu.Unlock()

	return &emptypb.Empty{}, nil
}

// Debug / recovery helper
func (p *Participant) GetTxStatus(
	ctx context.Context,
	req *api.TxStatusReq,
) (*api.TxStatusResp, error) {

	txID := req.GetTxId().GetId()

	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.txStates[txID]
	if !ok {
		return &api.TxStatusResp{
			TxId:  &api.TxId{Id: txID},
			State: api.TxState_TX_UNKNOWN,
		}, nil
	}

	return &api.TxStatusResp{
		TxId:  &api.TxId{Id: txID},
		State: st.state,
	}, nil
}
