// pkg/twopc/coord.go
package twopc

import (
	"context"
	"fmt"
	"log"
	"sync"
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
// OPTIMIZED: Runs local Paxos and remote RPC in PARALLEL for lower latency.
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
	// Phase 1: Prepare (PARALLEL)
	// =========================
	prepReq := &api.PrepareTxReq{
		TxId: txIDProto(cfg.TxID),
		Op: &api.TxOp{
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   int32(cfg.Amount),
		},
	}

	// Run local Paxos prepare AND remote prepare in PARALLEL
	var localPrepErr, remotePrepErr error
	var prepResp *api.PrepareTxResp
	var wgPrep sync.WaitGroup
	wgPrep.Add(2)

	// Goroutine 1: Local Paxos prepare
	go func() {
		defer wgPrep.Done()
		localPrepErr = cfg.LocalReplica.Propose2PC(ctx, &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhasePrepare,
		})
	}()

	// Goroutine 2: Remote participant prepare
	go func() {
		defer wgPrep.Done()
		ctxP, cancelP := context.WithTimeout(ctx, 3*time.Second)
		defer cancelP()
		prepResp, remotePrepErr = pcli.PrepareTx(ctxP, prepReq)
	}()

	// Wait for both to complete
	wgPrep.Wait()

	// Check results - if either failed, abort
	if localPrepErr != nil {
		// Local prepare failed - abort participant if they prepared
		if remotePrepErr == nil && prepResp != nil && prepResp.GetOk() {
			abortWithRetry(pcli, cfg.TxID)
		}
		return fmt.Errorf("local prepare failed: %w", localPrepErr)
	}

	if remotePrepErr != nil {
		// Remote prepare failed - abort locally
		_ = cfg.LocalReplica.Propose2PC(context.Background(), &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhaseAbort,
		})
		return fmt.Errorf("participant PrepareTx RPC failed: %w", remotePrepErr)
	}

	if !prepResp.GetOk() {
		// Participant voted NO - abort locally
		_ = cfg.LocalReplica.Propose2PC(context.Background(), &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhaseAbort,
		})
		abortWithRetry(pcli, cfg.TxID)
		return fmt.Errorf("participant prepare rejected: %s", prepResp.GetErr())
	}

	// =========================
	// Phase 2: Commit (PARALLEL)
	// =========================

	// Run local Paxos commit AND remote commit in PARALLEL
	var localCommitErr, remoteCommitErr error
	var wgCommit sync.WaitGroup
	wgCommit.Add(2)

	// Goroutine 1: Local Paxos commit
	go func() {
		defer wgCommit.Done()
		localCommitErr = cfg.LocalReplica.Propose2PC(ctx, &paxos.TwoPCTx{
			TxID:     cfg.TxID,
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   cfg.Amount,
			Phase:    paxos.TwoPCPhaseCommit,
		})
	}()

	// Goroutine 2: Remote participant commit (with retry)
	go func() {
		defer wgCommit.Done()
		remoteCommitErr = commitWithRetry(pcli, cfg.TxID)
	}()

	// Wait for both to complete
	wgCommit.Wait()

	// Check results
	if localCommitErr != nil {
		// Local commit failed - this is problematic as participant may have committed
		// In a real system, we'd need recovery logic here
		log.Printf("[2PC-COORD] WARNING: local commit failed but participant may have committed: %v", localCommitErr)
		return fmt.Errorf("local commit failed: %w", localCommitErr)
	}

	if remoteCommitErr != nil {
		// Remote commit failed after retries - transaction may be in inconsistent state
		// In a real system, we'd need recovery logic here
		log.Printf("[2PC-COORD] WARNING: remote commit failed after retries: %v", remoteCommitErr)
		return fmt.Errorf("participant CommitTx failed after retries: %w", remoteCommitErr)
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
