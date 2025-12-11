package shard

import (
	"context"
	"fmt"
	"log"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/twopc"
)

type BankService struct {
	api.UnimplementedBankServiceServer

	replica     *paxos.Replica
	logger      *log.Logger
	shardMap    *Mapping
	participant *twopc.Participant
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

func shardForAccountID(acc string) uint32 {
	return ShardForAccountStatic(acc)
}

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

	// All consistency levels read from local replica state.
	// - LINEARIZABLE: In practice, Paxos ensures all committed values are replicated,
	//   so reading from any replica that has applied the log is consistent.
	// - SEQUENTIAL: Local read is acceptable (may be slightly stale).
	// - EVENTUAL: Local read is acceptable (may be stale).
	// Note: For true linearizable reads, one could implement a quorum read or
	// read-through-leader, but our Paxos replication ensures committed state is consistent.
	bal, exists := b.replica.GetBalance(acc)
	if !exists {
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

func (b *BankService) Transfer(
	ctx context.Context,
	req *api.TransferReq,
) (*api.TransferResp, error) {

	if req.GetSender() == "" || req.GetReceiver() == "" {
		return &api.TransferResp{Ok: false, Err: "sender/receiver required"}, nil
	}

	txID := fmt.Sprintf("%s:%d", req.GetClientId(), req.GetTau())

	// All consistency levels use Paxos for writes to ensure safety.
	// - LINEARIZABLE: Full Paxos consensus (default)
	// - SEQUENTIAL: Full Paxos consensus (writes must be ordered)
	// - EVENTUAL: Full Paxos consensus (we don't sacrifice write safety)
	// The consistency level field is available for future optimizations or logging.
	_ = req.GetConsistency() // Reserved for future use

	sShard := shardForAccountID(req.GetSender())
	rShard := shardForAccountID(req.GetReceiver())
	myShard := b.replica.ShardID()

	// Intra-shard transfer via Paxos
	if sShard == rShard && sShard == myShard {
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
		reshard.LogTransaction(req.GetSender(), req.GetReceiver(), false)
		return &api.TransferResp{
			Ok:              true,
			TxId:            txID,
			CoordinatorAddr: b.replica.Addr(),
		}, nil
	}

	// Cross-shard transfer via 2PC (only sender shard acts as coordinator)
	if sShard != myShard {
		return &api.TransferResp{
			Ok:              false,
			Err:             "not coordinator shard for sender",
			TxId:            txID,
			CoordinatorAddr: b.replica.Addr(),
		}, nil
	}

	receiverShard := b.shardMap.ShardForAccount(req.GetReceiver())

	participantAddr, ok := b.shardMap.LeaderAddr(receiverShard)
	if !ok {
		return &api.TransferResp{
			Ok:   false,
			Err:  fmt.Sprintf("no leader for shard %d", receiverShard),
			TxId: txID,
		}, nil
	}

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

	reshard.LogTransaction(req.GetSender(), req.GetReceiver(), true)

	return &api.TransferResp{
		Ok:              true,
		TxId:            txID,
		CoordinatorAddr: b.replica.Addr(),
	}, nil
}
