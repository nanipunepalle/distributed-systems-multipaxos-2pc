package shard

import (
	"context"
	"fmt"
	"log"
	"strconv"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/twopc"
)

type BankService struct {
	api.UnimplementedBankServiceServer

	replica *paxos.Replica
	logger  *log.Logger

	shardMap    *Mapping
	participant *twopc.Participant // handy if you want local checks later
}

type BankConfig struct {
	Replica     *paxos.Replica
	ShardMap    *Mapping
	Participant *twopc.Participant
	Logger      *log.Logger
}

func NewBankService(cfg BankConfig) *BankService {
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &BankService{
		replica:     cfg.Replica,
		shardMap:    cfg.ShardMap,
		participant: cfg.Participant,
		logger:      cfg.Logger,
	}
}

// shard ranges from project: 1..3000, 3001..6000, 6001..9000
func shardForAccountID(acc string) uint32 {
	id, err := strconv.Atoi(acc)
	if err != nil {
		return 0
	}
	switch {
	case id >= 1 && id <= 3000:
		return 1
	case id >= 3001 && id <= 6000:
		return 2
	case id >= 6001 && id <= 9000:
		return 3
	default:
		return 0
	}
}

// --------------------------------------
// Balance: read from Paxos-replicated DB
// --------------------------------------
func (b *BankService) Balance(
	ctx context.Context,
	req *api.BalanceReq,
) (*api.BalanceResp, error) {

	acc := req.GetAccount()
	if acc == "" {
		return &api.BalanceResp{
			Ok:  false,
			Err: "empty account",
		}, nil
	}

	// Get balance directly from accounts map (not just modified accounts)
	bal, exists := b.replica.GetBalance(acc)
	if !exists {
		// Account doesn't exist in this shard
		return &api.BalanceResp{
			Ok:      true,
			Balance: 0,
			Err:     fmt.Sprintf("account %s not found in this shard", acc),
		}, nil
	}

	return &api.BalanceResp{
		Ok:         true,
		Balance:    bal,
		LeaderAddr: b.replica.Addr(),
	}, nil
}

// -----------------------------------------------------
// Transfer: INTRA-SHARD ONLY, via Paxos ClientRequest
// -----------------------------------------------------
func (b *BankService) Transfer(
	ctx context.Context,
	req *api.TransferReq,
) (*api.TransferResp, error) {

	if req.GetSender() == "" || req.GetReceiver() == "" {
		return &api.TransferResp{Ok: false, Err: "sender/receiver required"}, nil
	}

	txID := fmt.Sprintf("%s:%d", req.GetClientId(), req.GetTau())

	sShard := shardForAccountID(req.GetSender())
	rShard := shardForAccountID(req.GetReceiver())
	myShard := b.replica.ShardID()

	// -------- Intra-shard: old Paxos path --------
	if sShard == rShard && sShard == myShard {
		// your existing ClientRequest path:
		creq := &api.ClientReq{
			ClientId: req.GetClientId(),
			Tau:      req.GetTau(),
			Tx: &api.Tx{
				Sender:   req.GetSender(),
				Receiver: req.GetReceiver(),
				Amount:   req.GetAmount(),
			},
			ShardId: myShard,
		}

		resp, err := b.replica.ClientRequest(ctx, creq)
		if err != nil {
			return &api.TransferResp{
				Ok:              false,
				Err:             fmt.Sprintf("ClientRequest: %v", err),
				TxId:            txID,
				CoordinatorAddr: b.replica.Addr(),
			}, nil
		}
		if !resp.GetOk() {
			return &api.TransferResp{
				Ok:              false,
				Err:             resp.GetErr(),
				TxId:            txID,
				CoordinatorAddr: b.replica.Addr(),
			}, nil
		}
		// Log successful intra-shard transaction
		reshard.LogTransaction(req.GetSender(), req.GetReceiver(), false)
		return &api.TransferResp{
			Ok:              true,
			TxId:            txID,
			CoordinatorAddr: b.replica.Addr(),
		}, nil
	}

	// -------- Cross-shard: 2PC path --------
	// Only sender shard acts as coordinator.
	if sShard != myShard {
		// just tell client this isn't the right coordinator
		return &api.TransferResp{
			Ok:              false,
			Err:             "not coordinator shard for sender",
			TxId:            txID,
			CoordinatorAddr: b.replica.Addr(),
		}, nil
	}

	// senderShard := b.replica.ShardID()
	receiverShard := b.shardMap.ShardForAccount(req.GetReceiver())

	participantAddr, ok := b.shardMap.LeaderAddr(receiverShard)
	if !ok {
		return &api.TransferResp{
			Ok:   false,
			Err:  fmt.Sprintf("no leader for shard %d", receiverShard),
			TxId: txID,
		}, nil
	}

	// We ARE the sender shard; run 2PC with receiver shard.
	err := twopc.RunCoordinator2PC(ctx, twopc.CoordConfig{
		ClientId:        req.GetClientId(),
		Tau:             req.GetTau(),
		Sender:          req.GetSender(),
		Receiver:        req.GetReceiver(),
		Amount:          int64(req.GetAmount()),
		TxID:            txID,
		LocalReplica:    b.replica,
		ParticipantAddr: participantAddr,
	})
	if err != nil {
		b.logger.Printf("[BANK] 2PC failed: %v", err)
		return &api.TransferResp{
			Ok:              false,
			Err:             fmt.Sprintf("2PC failed: %v", err),
			TxId:            txID,
			CoordinatorAddr: b.replica.Addr(),
		}, nil
	}

	// Log successful cross-shard transaction
	reshard.LogTransaction(req.GetSender(), req.GetReceiver(), true)

	return &api.TransferResp{
		Ok:              true,
		TxId:            txID,
		CoordinatorAddr: b.replica.Addr(),
	}, nil
}
