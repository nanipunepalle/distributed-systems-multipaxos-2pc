package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/grpc"
)

type ClientConfig struct {
	Bootstrap     []string            `json:"bootstrap"` // e.g. [leader shard1, leader shard2, leader shard3]
	ShardMap      map[string]int      `json:"shard_map"` // account→shard (or prefix→shard)
	Nodes         map[string]string   `json:"nodes"`
	Clusters      map[string][]string `json:"clusters"`       // shardID ("1") -> [addr1, addr2, addr3]
	TotalAccounts int                 `json:"total_accounts"` // total number of accounts
}

func main() {
	configPath := flag.String("config", "configs/client.json", "client config")
	op := flag.String("op", "bal", "bal | transfer")
	account := flag.String("acc", "", "account for balance")
	sender := flag.String("sender", "", "sender for transfer")
	receiver := flag.String("receiver", "", "receiver for transfer")
	amount := flag.Int("amt", 0, "transfer amount")
	clientID := flag.String("cid", "c1", "client id")
	tau := flag.Int64("tau", time.Now().UnixNano(), "unique txn id")
	flag.Parse()

	// -------- load config -------
	var cfg ClientConfig
	cfgData, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("failed to read client config: %v", err)
	}
	if err := json.Unmarshal(cfgData, &cfg); err != nil {
		log.Fatalf("failed to parse client config: %v", err)
	}

	switch *op {
	case "bal":
		if *account == "" {
			log.Fatalf("balance requires -acc")
		}
		doBalance(cfg, *account)
	case "transfer":
		if *sender == "" || *receiver == "" || *amount == 0 {
			log.Fatalf("transfer requires -sender -receiver -amt")
		}
		doTransfer(cfg, *clientID, *tau, *sender, *receiver, int32(*amount))
	default:
		log.Fatalf("unknown op: %s", *op)
	}
}

//
// --------- shard helpers ---------
//

// shardForAccount returns shard id for a given account using cfg.ShardMap.
// It tries exact key, then first letter, then returns 0 if unknown.
// func shardForAccount(cfg ClientConfig, acc string) int {
// 	if acc == "" {
// 		return 0
// 	}
// 	// exact match
// 	if id, ok := cfg.ShardMap[acc]; ok {
// 		return id
// 	}
// 	// prefix match (first letter), e.g. "A" → 1
// 	if id, ok := cfg.ShardMap[acc[:1]]; ok {
// 		return id
// 	}
// 	return 0
// }

// shardForAccount returns shard id for a given account.
// Dynamic mode: calculates shard based on number of clusters in config.
// Fallback: if account is non-numeric, use cfg.ShardMap (for small tests).
func shardForAccount(cfg ClientConfig, acc string) int {
	acc = strings.TrimSpace(acc)
	if acc == "" {
		return 0
	}

	// Determine number of shards from config
	numShards := len(cfg.Clusters)
	if numShards == 0 {
		numShards = 3 // Default fallback
	}
	totalAccounts := cfg.TotalAccounts
	if totalAccounts == 0 {
		totalAccounts = 9000 // Default for backward compatibility
	}
	accountsPerShard := totalAccounts / numShards

	// --- Primary path: numeric id ---
	if id, err := strconv.Atoi(acc); err == nil {
		if id < 1 || id > totalAccounts {
			return 0
		}
		// Calculate shard dynamically
		shard := ((id - 1) / accountsPerShard) + 1
		if shard > numShards {
			shard = numShards
		}
		return shard
	}

	// --- Fallback: old ShardMap behavior (for A,B,C... tests) ---
	if id, ok := cfg.ShardMap[acc]; ok {
		return id
	}
	if len(acc) > 0 {
		if id, ok := cfg.ShardMap[acc[:1]]; ok {
			return id
		}
	}
	return 0
}

// bootstrapForAccount returns a slice of addresses for the account's shard.
// It returns ALL nodes in the cluster (not just bootstrap) to enable failover
// when the leader is unavailable.
func bootstrapForAccount(cfg ClientConfig, acc string) []string {
	shardID := shardForAccount(cfg, acc)
	if shardID <= 0 {
		// unknown shard → just use all bootstrap nodes as-is
		return cfg.Bootstrap
	}

	// Get all nodes in this shard's cluster
	shardKey := strconv.Itoa(shardID)
	clusterNodes, ok := cfg.Clusters[shardKey]
	if ok && len(clusterNodes) > 0 {
		// Return all nodes in the cluster, with bootstrap first
		out := make([]string, 0, len(clusterNodes))
		bootstrap := ""
		if shardID <= len(cfg.Bootstrap) {
			bootstrap = cfg.Bootstrap[shardID-1]
		}

		// Add bootstrap first if it exists
		if bootstrap != "" {
			out = append(out, bootstrap)
		}

		// Add other cluster nodes
		for _, addr := range clusterNodes {
			if addr != bootstrap {
				out = append(out, addr)
			}
		}
		return out
	}

	// Fallback to old behavior if clusters not defined
	if shardID > len(cfg.Bootstrap) {
		return cfg.Bootstrap
	}

	preferred := cfg.Bootstrap[shardID-1]
	out := []string{preferred}

	for i, addr := range cfg.Bootstrap {
		if i == shardID-1 {
			continue
		}
		out = append(out, addr)
	}
	return out
}

// -----------------------------
// BALANCE REQUEST
// -----------------------------
func doBalance(cfg ClientConfig, acc string) {
	req := &api.BalanceReq{
		Account: acc,
	}

	// pick addresses based on which shard owns this account
	addrs := bootstrapForAccount(cfg, acc)
	log.Printf("[BAL] account=%s shard=%d targets=%v",
		acc, shardForAccount(cfg, acc), addrs)

	for _, addr := range addrs {
		resp, redirect, err := sendBalanceRPC(addr, req)
		if err != nil {
			log.Printf("[BAL] error contacting %s: %v", addr, err)
			continue
		}

		if redirect != "" {
			log.Printf("[BAL] redirect to leader %s", redirect)
			resp, _, err = sendBalanceRPC(redirect, req)
			if err != nil {
				log.Printf("[BAL] redirect failed: %v", err)
				continue
			}
		}

		log.Printf("[BAL] account=%s balance=%d via %s", acc, resp.Balance, addr)
		return
	}

	log.Fatalf("[BAL] all bootstrap nodes failed")
}

func sendBalanceRPC(addr string, req *api.BalanceReq) (*api.BalanceResp, string, error) {
	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		return nil, "", fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	client := api.NewBankServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.Balance(ctx, req)
	if err != nil {
		return nil, "", err
	}

	// If leader_addr is given → redirect
	if resp.LeaderAddr != "" && resp.LeaderAddr != addr {
		return resp, resp.LeaderAddr, nil
	}

	return resp, "", nil
}

// -----------------------------
// TRANSFER REQUEST
// -----------------------------
func doTransfer(cfg ClientConfig, clientID string, tau int64, s string, r string, amt int32) {
	req := &api.TransferReq{
		ClientId: clientID,
		Tau:      tau,
		Sender:   s,
		Receiver: r,
		Amount:   amt,
	}

	// For now, route based on sender's shard (coordinator shard)
	addrs := bootstrapForAccount(cfg, s)
	log.Printf("[XFER] tx=(%s -> %s amt=%d) tau=%d senderShard=%d targets=%v",
		s, r, amt, tau, shardForAccount(cfg, s), addrs)

	for _, addr := range addrs {
		resp, redirect, err := sendTransferRPC(addr, req)
		if err != nil {
			log.Printf("[XFER] error contacting %s: %v", addr, err)
			continue
		}

		if redirect != "" {
			log.Printf("[XFER] redirect to coordinator %s", redirect)
			resp, _, err = sendTransferRPC(redirect, req)
			if err != nil {
				log.Printf("[XFER] redirect failed: %v", err)
				continue
			}
		}

		if resp.Ok {
			log.Printf("[XFER] success tx_id=%s via %s", resp.TxId, addr)
		} else {
			log.Printf("[XFER] failed: %s", resp.Err)
		}
		return
	}

	log.Fatalf("[XFER] all bootstrap nodes failed")
}

func sendTransferRPC(addr string, req *api.TransferReq) (*api.TransferResp, string, error) {
	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		return nil, "", fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	client := api.NewBankServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp, err := client.Transfer(ctx, req)
	if err != nil {
		return nil, "", err
	}

	if resp.CoordinatorAddr != "" && resp.CoordinatorAddr != addr {
		return resp, resp.CoordinatorAddr, nil
	}

	return resp, "", nil
}
