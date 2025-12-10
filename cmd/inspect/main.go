package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// ---------------------------------------------
// Client config
// ---------------------------------------------

type ClientConfig struct {
	Clusters      map[int][]string `json:"clusters"`       // shardID → node addresses
	TotalAccounts int              `json:"total_accounts"` // total number of accounts
}

// Dynamic shard mapping based on config
func shardForID(cfg ClientConfig, id int) int {
	numShards := len(cfg.Clusters)
	if numShards == 0 {
		numShards = 3 // fallback
	}
	totalAccounts := cfg.TotalAccounts
	if totalAccounts == 0 {
		totalAccounts = 9000 // fallback
	}
	if id < 1 || id > totalAccounts {
		return 0
	}
	accountsPerShard := totalAccounts / numShards
	shard := ((id - 1) / accountsPerShard) + 1
	if shard > numShards {
		shard = numShards
	}
	return shard
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.Dial(addr, grpc.WithInsecure())
}

// ---------------------------------------------
// PrintBalance(id)
// ---------------------------------------------

func runPrintBalance(cfg ClientConfig, id int) {
	shard := shardForID(cfg, id)
	if shard == 0 {
		fmt.Printf("Invalid ID %d\n", id)
		return
	}
	nodes := cfg.Clusters[shard]
	fmt.Printf("PrintBalance(%d); Output: ", id)

	account := strconv.Itoa(id)

	for i, addr := range nodes {
		conn, err := dial(addr)
		if err != nil {
			fmt.Printf("%s:ERR ", addr)
			continue
		}
		client := api.NewBankServiceClient(conn)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		resp, err := client.Balance(ctx, &api.BalanceReq{Account: account})
		if err != nil {
			fmt.Printf("%s:ERR ", addr)
		} else {
			if i > 0 {
				fmt.Print(", ")
			}
			fmt.Printf("%s : %d", addr, resp.Balance)
		}
		conn.Close()
	}
	fmt.Println()
}

// ---------------------------------------------
// PrintDB()
// ---------------------------------------------

func runPrintDB(cfg ClientConfig) {
	fmt.Println("PrintDB() OUTPUT:\n")

	// Sort shards for consistent ordering
	shards := make([]int, 0, len(cfg.Clusters))
	for shard := range cfg.Clusters {
		shards = append(shards, shard)
	}
	sort.Ints(shards)

	for _, shard := range shards {
		nodes := cfg.Clusters[shard]
		fmt.Printf("Cluster %d:\n", shard)

		for _, addr := range nodes {
			conn, err := dial(addr)
			if err != nil {
				fmt.Printf("  %s: dial error\n", addr)
				continue
			}
			client := api.NewPaxosReplicaClient(conn)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			resp, err := client.PrintDB(ctx, &emptypb.Empty{})
			if err != nil {
				fmt.Printf("  %s: RPC error: %v\n", addr, err)
				conn.Close()
				continue
			}

			fmt.Printf("  %s:\n", addr)
			for _, p := range resp.Pairs {
				fmt.Printf("    %s : %d\n", p.Account, p.Balance)
			}
			conn.Close()
			fmt.Println()
		}
	}
}

// ---------------------------------------------
// PrintView()
// ---------------------------------------------

func runPrintView(cfg ClientConfig) {
	fmt.Println("PrintView() OUTPUT:\n")

	// Sort shards for consistent ordering
	shards := make([]int, 0, len(cfg.Clusters))
	for shard := range cfg.Clusters {
		shards = append(shards, shard)
	}
	sort.Ints(shards)

	for _, shard := range shards {
		nodes := cfg.Clusters[shard]
		fmt.Printf("Cluster %d:\n", shard)

		for _, addr := range nodes {
			conn, err := dial(addr)
			if err != nil {
				fmt.Printf("  %s: dial error\n", addr)
				continue
			}
			client := api.NewPaxosReplicaClient(conn)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			resp, err := client.PrintView(ctx, &emptypb.Empty{})
			if err != nil {
				fmt.Printf("  %s: RPC error: %v\n", addr, err)
				conn.Close()
				continue
			}

			fmt.Printf("  %s:\n", addr)
			for _, v := range resp.Views {
				fmt.Printf("    NewView: Ballot(n=%d,id=%s) Leader=%s Entries=%d\n",
					v.B.GetN(),
					v.B.GetId(),
					v.LeaderAddr,
					len(v.Entries),
				)
			}
			conn.Close()
		}
		fmt.Println()
	}
}

// ---------------------------------------------
// PrintReshard() - Triggers resharding and prints moves
// ---------------------------------------------

func runPrintReshard(cfg ClientConfig, txlogPath string, dryRun bool) {
	fmt.Println("PrintReshard() OUTPUT:\n")

	// Load all transaction logs (from all nodes)
	dataDir := "data"
	records, err := reshard.LoadAllTxLogs(dataDir)
	if err != nil {
		fmt.Printf("Error loading transaction logs: %v\n", err)
	}

	// Also try to load from specified path if different
	if singleRecords, err := loadTxLog(txlogPath); err == nil {
		// Merge and deduplicate
		records = append(records, singleRecords...)
	}

	if len(records) == 0 {
		fmt.Println("No transactions found in log")
		fmt.Println("Make sure to run some transactions first.")
		fmt.Println("Looking in: data/txlog-*.json and", txlogPath)
		return
	}

	fmt.Printf("Loaded %d transactions from data/txlog-*.json\n\n", len(records))

	// Compute the reshard plan using FM algorithm
	numShards := len(cfg.Clusters)
	if numShards == 0 {
		numShards = 3 // fallback
	}
	partCfg := reshard.DefaultPartitionConfig()
	result := reshard.Partition(records, numShards, partCfg)

	fmt.Printf("Optimization: Cut %d → %d (%.1f%% improvement)\n",
		result.InitialCutSize, result.FinalCutSize,
		float64(result.InitialCutSize-result.FinalCutSize)/float64(result.InitialCutSize)*100)
	fmt.Printf("Accounts to move: %d\n\n", result.NumMoves)

	if result.NumMoves == 0 {
		fmt.Println("No accounts need to be moved.")
		return
	}

	// Sort moves by account for consistent output
	type moveInfo struct {
		account  string
		oldShard int
		newShard int
	}
	var moves []moveInfo
	for account, newShard := range result.Moves {
		oldShard := shardForID(cfg, parseAccountID(account))
		moves = append(moves, moveInfo{account, oldShard, newShard})
	}
	sort.Slice(moves, func(i, j int) bool {
		return parseAccountID(moves[i].account) < parseAccountID(moves[j].account)
	})

	if dryRun {
		fmt.Println("DRY RUN - showing planned moves without executing:\n")
		for _, m := range moves {
			fmt.Printf("(%s, %d, %d)\n", m.account, m.oldShard, m.newShard)
		}
		return
	}

	// Execute the moves
	fmt.Println("Executing resharding...\n")
	successCount := 0
	failCount := 0

	for _, m := range moves {
		success := executeMove(cfg, m.account, m.oldShard, m.newShard)
		if success {
			fmt.Printf("(%s, %d, %d)\n", m.account, m.oldShard, m.newShard)
			successCount++
		} else {
			fmt.Printf("(%s, %d, %d) - FAILED\n", m.account, m.oldShard, m.newShard)
			failCount++
		}
	}

	fmt.Printf("\nReshard complete: %d successful, %d failed\n", successCount, failCount)
}

// executeMove moves an account from source shard to destination shard
// It moves from ALL nodes in source cluster and to ALL nodes in destination cluster
func executeMove(cfg ClientConfig, account string, srcShard, dstShard int) bool {
	// Get source and destination node addresses
	srcNodes := cfg.Clusters[srcShard]
	dstNodes := cfg.Clusters[dstShard]

	if len(srcNodes) == 0 || len(dstNodes) == 0 {
		return false
	}

	// First, get the balance from the first responding source node
	var balance int64
	var gotBalance bool

	for _, srcAddr := range srcNodes {
		conn, err := dial(srcAddr)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		// Just get the balance first (via Balance RPC)
		balResp, err := api.NewBankServiceClient(conn).Balance(ctx, &api.BalanceReq{Account: account})
		cancel()
		conn.Close()

		if err == nil && balResp.GetOk() {
			balance = balResp.GetBalance()
			gotBalance = true
			break
		}
	}

	if !gotBalance {
		return false
	}

	// Move OUT from ALL source nodes
	srcSuccessCount := 0
	for _, srcAddr := range srcNodes {
		conn, err := dial(srcAddr)
		if err != nil {
			continue
		}
		paxosClient := api.NewPaxosReplicaClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		resp, err := paxosClient.MoveAccountOut(ctx, &api.MoveAccountOutReq{Account: account})
		cancel()
		conn.Close()

		if err == nil && resp.GetOk() {
			srcSuccessCount++
		}
	}

	if srcSuccessCount == 0 {
		return false
	}

	// Move IN to ALL destination nodes
	dstSuccessCount := 0
	for _, dstAddr := range dstNodes {
		conn, err := dial(dstAddr)
		if err != nil {
			continue
		}
		client := api.NewPaxosReplicaClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		resp, err := client.MoveAccountIn(ctx, &api.MoveAccountInReq{
			Account: account,
			Balance: balance,
		})
		cancel()
		conn.Close()

		if err == nil && resp.GetOk() {
			dstSuccessCount++
		}
	}

	// Consider success if at least one node in each cluster was updated
	return srcSuccessCount > 0 && dstSuccessCount > 0
}

func loadTxLog(path string) ([]reshard.TxRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var records []reshard.TxRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}

	return records, nil
}

func parseAccountID(acc string) int {
	id, _ := strconv.Atoi(acc)
	return id
}

// ---------------------------------------------
// MAIN
// ---------------------------------------------

func main() {
	cfgPath := flag.String("client-config", "configs/client.json", "client config JSON")
	txlogPath := flag.String("txlog", "data/txlog.json", "transaction log path for reshard")
	dryRun := flag.Bool("dry-run", false, "show reshard plan without executing")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		fmt.Println("Usage:")
		fmt.Println("  inspect bal <id>")
		fmt.Println("  inspect db")
		fmt.Println("  inspect view")
		fmt.Println("  inspect reshard [-dry-run] [-txlog=path]")
		return
	}

	// Load config
	var cfg ClientConfig
	b, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatalf("read config: %v", err)
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}

	// dispatch
	cmd := args[0]

	switch cmd {

	case "bal":
		if len(args) != 2 {
			log.Fatalf("Usage: inspect bal <id>")
		}
		id, err := strconv.Atoi(args[1])
		if err != nil {
			log.Fatalf("bad id: %v", err)
		}
		runPrintBalance(cfg, id)

	case "db":
		runPrintDB(cfg)

	case "view":
		runPrintView(cfg)

	case "reshard":
		runPrintReshard(cfg, *txlogPath, *dryRun)

	default:
		fmt.Println("Unknown command:", cmd)
		fmt.Println("Usage:")
		fmt.Println("  inspect bal <id>")
		fmt.Println("  inspect db")
		fmt.Println("  inspect view")
		fmt.Println("  inspect reshard [-dry-run] [-txlog=path]")
	}
}
