package shard

import (
	"context"
	"fmt"
	"log"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"google.golang.org/protobuf/types/known/emptypb"
)

type BankService struct {
	api.UnimplementedBankServiceServer

	replica *paxos.Replica // <--- pointer
	logger  *log.Logger
}

type BankConfig struct {
	Replica *paxos.Replica // <--- pointer
	Logger  *log.Logger
}

func NewBankService(cfg BankConfig) *BankService {
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &BankService{
		replica: cfg.Replica,
		logger:  cfg.Logger,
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

	dump, err := b.replica.PrintDB(ctx, &emptypb.Empty{})
	if err != nil {
		b.logger.Printf("[BANK] PrintDB error: %v", err)
		return &api.BalanceResp{
			Ok:  false,
			Err: fmt.Sprintf("PrintDB: %v", err),
		}, nil
	}

	var bal int64
	found := false
	for _, p := range dump.Pairs {
		if p.Account == acc {
			bal = p.Balance
			found = true
			break
		}
	}

	if !found {
		// treat missing as 0 balance
		bal = 0
	}

	return &api.BalanceResp{
		Ok:         true,
		Balance:    bal,
		LeaderAddr: b.replica.Addr(), // for now, tell client “talk to me”
	}, nil
}

// -----------------------------------------------------
// Transfer: INTRA-SHARD ONLY, via Paxos ClientRequest
// -----------------------------------------------------
func (b *BankService) Transfer(
	ctx context.Context,
	req *api.TransferReq,
) (*api.TransferResp, error) {

	// For now we assume client only sends intra-shard txns to the right shard.
	// Cross-shard support will come later with 2PC.

	if req.GetSender() == "" || req.GetReceiver() == "" {
		return &api.TransferResp{
			Ok:  false,
			Err: "sender/receiver required",
		}, nil
	}

	txID := fmt.Sprintf("%s:%d", req.GetClientId(), req.GetTau())

	// Build Paxos client request
	creq := &api.ClientReq{
		ClientId: req.GetClientId(),
		Tau:      req.GetTau(),
		Tx: &api.Tx{
			Sender:   req.GetSender(),
			Receiver: req.GetReceiver(),
			Amount:   req.GetAmount(),
		},
		ShardId: b.replica.ShardID(), // optional; if unused in your code, ignore
	}

	resp, err := b.replica.ClientRequest(ctx, creq)
	if err != nil {
		b.logger.Printf("[BANK] ClientRequest error: %v", err)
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

	return &api.TransferResp{
		Ok:              true,
		TxId:            txID,
		CoordinatorAddr: b.replica.Addr(),
	}, nil
}
