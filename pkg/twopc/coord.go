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
	maxRetries      = 3
	decisionTimeout = 3 * time.Second
)

type CoordConfig struct {
	ClientId string
	Tau      int64

	Sender   string
	Receiver string
	Amount   int64
	TxID     string

	LocalReplica    *paxos.Replica
	ParticipantAddr string
}

func txIDProto(id string) *api.TxId { return &api.TxId{Id: id} }

// RunCoordinator2PC executes 2PC across local coordinator and remote participant shards.
// Both phases run through Paxos consensus. Local and remote operations run in parallel.
func RunCoordinator2PC(ctx context.Context, cfg CoordConfig) error {
	if cfg.LocalReplica == nil {
		return fmt.Errorf("RunCoordinator2PC: LocalReplica is nil")
	}
	if cfg.ParticipantAddr == "" {
		return fmt.Errorf("RunCoordinator2PC: ParticipantAddr is empty")
	}

	conn, err := grpc.Dial(cfg.ParticipantAddr, grpc.WithInsecure())
	if err != nil {
		return fmt.Errorf("dial participant(%s): %w", cfg.ParticipantAddr, err)
	}
	defer conn.Close()

	pcli := api.NewTwoPCParticipantClient(conn)

	// Phase 1: Prepare
	prepReq := &api.PrepareTxReq{
		TxId: txIDProto(cfg.TxID),
		Op: &api.TxOp{
			Sender:   cfg.Sender,
			Receiver: cfg.Receiver,
			Amount:   int32(cfg.Amount),
		},
	}

	// Run local and remote prepare in parallel
	var localPrepErr, remotePrepErr error
	var prepResp *api.PrepareTxResp
	var wgPrep sync.WaitGroup
	wgPrep.Add(2)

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

	go func() {
		defer wgPrep.Done()
		ctxP, cancelP := context.WithTimeout(ctx, 3*time.Second)
		defer cancelP()
		prepResp, remotePrepErr = pcli.PrepareTx(ctxP, prepReq)
	}()

	wgPrep.Wait()

	if localPrepErr != nil {
		if remotePrepErr == nil && prepResp != nil && prepResp.GetOk() {
			abortWithRetry(pcli, cfg.TxID)
		}
		return fmt.Errorf("local prepare failed: %w", localPrepErr)
	}

	if remotePrepErr != nil {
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

	// Phase 2: Commit
	var localCommitErr, remoteCommitErr error
	var wgCommit sync.WaitGroup
	wgCommit.Add(2)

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

	go func() {
		defer wgCommit.Done()
		remoteCommitErr = commitWithRetry(pcli, cfg.TxID)
	}()

	wgCommit.Wait()

	if localCommitErr != nil {
		log.Printf("[2PC-COORD] WARNING: local commit failed but participant may have committed: %v", localCommitErr)
		return fmt.Errorf("local commit failed: %w", localCommitErr)
	}

	if remoteCommitErr != nil {
		log.Printf("[2PC-COORD] WARNING: remote commit failed after retries: %v", remoteCommitErr)
		return fmt.Errorf("participant CommitTx failed after retries: %w", remoteCommitErr)
	}

	return nil
}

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

		log.Printf("[2PC-COORD] CommitTx attempt %d/%d: participant returned ack=false for tx=%s: %s",
			attempt, maxRetries, txID, resp.GetErr())
	}

	return fmt.Errorf("no ACK after %d attempts", maxRetries)
}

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

		log.Printf("[2PC-COORD] AbortTx attempt %d/%d: participant returned ack=false for tx=%s: %s",
			attempt, maxRetries, txID, resp.GetErr())
	}

	return fmt.Errorf("no ACK after %d attempts", maxRetries)
}
