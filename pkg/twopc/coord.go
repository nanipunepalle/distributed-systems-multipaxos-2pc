// pkg/twopc/coord.go
package twopc

import (
	"context"
	"fmt"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"google.golang.org/grpc"
)

type CoordConfig struct {
	ClientId string
	Tau      int64

	Sender   string
	Receiver string
	Amount   int64
	TxID     string // e.g. "client:tau"

	// Local coordinator shard replica
	LocalReplica *paxos.Replica

	// Address of the **participant leader** (remote shard).
	// This is computed by the caller (e.g. shard package) using its Mapping.
	ParticipantAddr string
}

// helper to build TxId proto
func txIDProto(id string) *api.TxId { return &api.TxId{Id: id} }

// RunCoordinator2PC executes the two-phase commit across
// the local coordinator shard and the remote participant shard.
// Both prepare and commit phases run through Paxos consensus.
func RunCoordinator2PC(ctx context.Context, cfg CoordConfig) error {
	if cfg.LocalReplica == nil {
		return fmt.Errorf("RunCoordinator2PC: LocalReplica is nil")
	}
	if cfg.ParticipantAddr == "" {
		return fmt.Errorf("RunCoordinator2PC: ParticipantAddr is empty")
	}

	// Dial participant leader.
	conn, err := grpc.Dial(cfg.ParticipantAddr, grpc.WithInsecure())
	if err != nil {
		return fmt.Errorf("dial participant(%s): %w", cfg.ParticipantAddr, err)
	}
	defer conn.Close()

	pcli := api.NewTwoPCParticipantClient(conn)

	// =========================
	// Phase 1: Prepare
	// =========================
	prepReq := &api.PrepareTxReq{
		TxId: txIDProto(cfg.TxID),
		Op: &api.TxOp{
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   int32(cfg.Amount),
		},
	}

	ctxP, cancelP := context.WithTimeout(ctx, 3*time.Second)
	defer cancelP()

	// 1) Prepare locally on coordinator shard first (run Paxos consensus).
	if err := cfg.LocalReplica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     cfg.TxID,
		Sender:   cfg.Sender,
		Receiver: cfg.Receiver,
		Amount:   cfg.Amount,
		Phase:    paxos.TwoPCPhasePrepare,
	}); err != nil {
		return fmt.Errorf("local prepare failed: %w", err)
	}

	// 2) Ask receiver shard to prepare (they will run Paxos consensus).
	prepResp, err := pcli.PrepareTx(ctxP, prepReq)
	if err != nil {
		// Abort locally since participant couldn't be reached.
		_ = cfg.LocalReplica.Propose2PC(context.Background(), &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhaseAbort,
		})
		return fmt.Errorf("participant PrepareTx RPC failed: %w", err)
	}
	if !prepResp.GetOk() {
		// Abort locally since participant rejected.
		_ = cfg.LocalReplica.Propose2PC(context.Background(), &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhaseAbort,
		})
		return fmt.Errorf("participant prepare rejected: %s", prepResp.GetErr())
	}

	// =========================
	// Phase 2: Commit
	// =========================
	decReq := &api.CommitTxReq{TxId: txIDProto(cfg.TxID)}

	// First commit locally (run Paxos consensus).
	if err := cfg.LocalReplica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     cfg.TxID,
		Sender:   cfg.Sender,
		Receiver: cfg.Receiver,
		Amount:   cfg.Amount,
		Phase:    paxos.TwoPCPhaseCommit,
	}); err != nil {
		// Abort participant if local commit failed.
		_, _ = pcli.AbortTx(context.Background(), &api.AbortTxReq{TxId: txIDProto(cfg.TxID)})
		return fmt.Errorf("local commit failed: %w", err)
	}

	// Then commit on receiver shard (they will run Paxos consensus).
	ctxC, cancelC := context.WithTimeout(ctx, 3*time.Second)
	defer cancelC()
	if _, err := pcli.CommitTx(ctxC, decReq); err != nil {
		// In a real system we'd repair later; for project we just surface error.
		return fmt.Errorf("participant CommitTx RPC failed: %w", err)
	}

	return nil
}
