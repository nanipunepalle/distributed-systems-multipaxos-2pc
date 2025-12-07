// pkg/twopc/coord.go
package twopc

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"google.golang.org/grpc"
)

const (
	// Number of times to retry commit/abort if no ACK received
	maxRetries = 3
	// Timeout for each commit/abort RPC
	decisionTimeout = 3 * time.Second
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
		// No need to abort participant - they never prepared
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
		// Participant already knows they rejected, so they should abort themselves.
		// But send abort with retry to be safe (in case they partially prepared).
		abortWithRetry(pcli, cfg.TxID)
		return fmt.Errorf("participant prepare rejected: %s", prepResp.GetErr())
	}

	// =========================
	// Phase 2: Commit
	// =========================

	// First commit locally (run Paxos consensus).
	if err := cfg.LocalReplica.Propose2PC(ctx, &paxos.TwoPCTx{
		TxID:     cfg.TxID,
		Sender:   cfg.Sender,
		Receiver: cfg.Receiver,
		Amount:   cfg.Amount,
		Phase:    paxos.TwoPCPhaseCommit,
	}); err != nil {
		// Abort participant if local commit failed.
		abortWithRetry(pcli, cfg.TxID)
		return fmt.Errorf("local commit failed: %w", err)
	}

	// Then commit on receiver shard with retry until ACK received.
	if err := commitWithRetry(pcli, cfg.TxID); err != nil {
		return fmt.Errorf("participant CommitTx failed after retries: %w", err)
	}

	return nil
}

// commitWithRetry sends commit to participant and retries until ACK is received.
func commitWithRetry(pcli api.TwoPCParticipantClient, txID string) error {
	req := &api.CommitTxReq{TxId: txIDProto(txID)}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), decisionTimeout)
		resp, err := pcli.CommitTx(ctx, req)
		cancel()

		if err != nil {
			log.Printf("[2PC-COORD] CommitTx attempt %d/%d failed for tx=%s: %v",
				attempt, maxRetries, txID, err)
			continue
		}

		if resp.GetAck() {
			log.Printf("[2PC-COORD] CommitTx ACK received for tx=%s on attempt %d", txID, attempt)
			return nil
		}

		// ACK=false means consensus failed on participant side, retry
		log.Printf("[2PC-COORD] CommitTx attempt %d/%d: participant returned ack=false for tx=%s: %s",
			attempt, maxRetries, txID, resp.GetErr())
	}

	return fmt.Errorf("no ACK after %d attempts", maxRetries)
}

// abortWithRetry sends abort to participant and retries until ACK is received.
func abortWithRetry(pcli api.TwoPCParticipantClient, txID string) error {
	req := &api.AbortTxReq{TxId: txIDProto(txID)}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), decisionTimeout)
		resp, err := pcli.AbortTx(ctx, req)
		cancel()

		if err != nil {
			log.Printf("[2PC-COORD] AbortTx attempt %d/%d failed for tx=%s: %v",
				attempt, maxRetries, txID, err)
			continue
		}

		if resp.GetAck() {
			log.Printf("[2PC-COORD] AbortTx ACK received for tx=%s on attempt %d", txID, attempt)
			return nil
		}

		// ACK=false means consensus failed on participant side, retry
		log.Printf("[2PC-COORD] AbortTx attempt %d/%d: participant returned ack=false for tx=%s: %s",
			attempt, maxRetries, txID, resp.GetErr())
	}

	return fmt.Errorf("no ACK after %d attempts", maxRetries)
}
