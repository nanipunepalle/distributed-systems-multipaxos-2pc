// cmd/reshard/main.go
// Shard redistribution tool using hypergraph partitioning.
//
// This tool analyzes transaction history and computes optimal shard assignments
// to minimize cross-shard transactions while maintaining balanced shards.
//
// Usage:
//   go run cmd/reshard/main.go [command] [flags]
//
// Commands:
//   analyze  - Analyze transaction log and show statistics
//   plan     - Compute new shard assignments (dry run)
//   execute  - Execute shard redistribution (moves data)
//
// Examples:
//   go run cmd/reshard/main.go analyze
//   go run cmd/reshard/main.go plan -output=reshard_plan.json
//   go run cmd/reshard/main.go execute -plan=reshard_plan.json

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
	"google.golang.org/grpc"
)

// ClientConfig matches configs/client.json
type ClientConfig struct {
	Clusters      map[int][]string `json:"clusters"`       // shardID → node addresses
	TotalAccounts int              `json:"total_accounts"` // total number of accounts
}

// Global config loaded from client.json
var globalConfig ClientConfig
var numShards int
var totalAccounts int

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]

	switch command {
	case "analyze":
		analyzeCmd(os.Args[2:])
	case "plan":
		planCmd(os.Args[2:])
	case "execute":
		executeCmd(os.Args[2:])
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`
╔════════════════════════════════════════════════════════════╗
║         Shard Redistribution Tool (Hypergraph)             ║
╚════════════════════════════════════════════════════════════╝

Usage: reshard <command> [flags]

Commands:
  analyze   Analyze transaction log and show statistics
  plan      Compute optimal shard assignments (dry run)
  execute   Execute shard redistribution (moves data)

Examples:
  reshard analyze
  reshard plan -output=plan.json
  reshard execute -plan=plan.json

Flags for 'analyze':
  -config string   Path to client config (default: configs/client.json)
  -txlog string    Path to transaction log directory (default: data)

Flags for 'plan':
  -config string     Path to client config (default: configs/client.json)
  -txlog string      Path to transaction log directory (default: data)
  -output string     Output file for redistribution plan
  -algorithm string  Algorithm: "fm" or "lp" (default: fm)
  -imbalance float   Max allowed imbalance (default: 0.1)

Flags for 'execute':
  -config string   Path to client config (default: configs/client.json)
  -plan string     Path to redistribution plan
  -dry-run         Show what would be done without executing
`)
}

func loadConfig(configPath string) error {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("read config: %w", err)
	}

	// First unmarshal to get raw clusters (string keys)
	var rawCfg struct {
		Clusters      map[string][]string `json:"clusters"`
		TotalAccounts int                 `json:"total_accounts"`
	}
	if err := json.Unmarshal(data, &rawCfg); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}

	// Convert string keys to int
	globalConfig.Clusters = make(map[int][]string)
	for k, v := range rawCfg.Clusters {
		var shardID int
		fmt.Sscanf(k, "%d", &shardID)
		globalConfig.Clusters[shardID] = v
	}
	globalConfig.TotalAccounts = rawCfg.TotalAccounts

	// Set global values
	numShards = len(globalConfig.Clusters)
	if numShards == 0 {
		numShards = 3
	}
	totalAccounts = globalConfig.TotalAccounts
	if totalAccounts == 0 {
		totalAccounts = 9000
	}

	// Configure reshard package
	reshard.SetReshardConfig(numShards, totalAccounts)

	return nil
}

func shardForAccount(id int) int {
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

func analyzeCmd(args []string) {
	fs := flag.NewFlagSet("analyze", flag.ExitOnError)
	configPath := fs.String("config", "configs/client.json", "Path to client config")
	txlogPath := fs.String("txlog", "data", "Path to transaction log directory")
	fs.Parse(args)

	if err := loadConfig(*configPath); err != nil {
		fmt.Printf("⚠️  Warning: %v (using defaults)\n", err)
		numShards = 3
		totalAccounts = 9000
		reshard.SetReshardConfig(numShards, totalAccounts)
	}

	fmt.Println("\n📊 Analyzing Transaction Log...")
	fmt.Printf("   Config: %s\n", *configPath)
	fmt.Printf("   Source: %s/txlog-*.json\n", *txlogPath)
	fmt.Printf("   Clusters: %d, Accounts: %d\n\n", numShards, totalAccounts)

	// Load all transaction logs from all nodes
	records, err := reshard.LoadAllTxLogs(*txlogPath)
	if err != nil {
		fmt.Printf("⚠️  Warning loading logs: %v\n", err)
	}

	if len(records) == 0 {
		fmt.Println("⚠️  No transactions found in log")
		fmt.Println("   Make sure nodes are running and transactions have been executed.")
		return
	}

	// Analyze transactions
	analysis := reshard.AnalyzeTransactions(records)

	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("                 TRANSACTION ANALYSIS")
	fmt.Println(strings.Repeat("=", 60))

	fmt.Printf("\n📈 Transaction Summary:\n")
	fmt.Printf("   Total Transactions:  %d\n", analysis.TotalTransactions)
	fmt.Printf("   Cross-shard:         %d (%.1f%%)\n",
		analysis.CrossShardCount,
		pct(analysis.CrossShardCount, analysis.TotalTransactions))
	fmt.Printf("   Intra-shard:         %d (%.1f%%)\n",
		analysis.IntraShardCount,
		pct(analysis.IntraShardCount, analysis.TotalTransactions))

	fmt.Printf("\n🔥 Hotspot Accounts (most active):\n")
	for i, acc := range analysis.Hotspots {
		freq := analysis.AccountFrequency[acc]
		fmt.Printf("   %d. Account %s: %d transactions\n", i+1, acc, freq)
	}

	// Show top transaction pairs
	fmt.Printf("\n🔗 Top Transaction Pairs:\n")
	type pairFreq struct {
		pair string
		freq int
	}
	var pairs []pairFreq
	for pair, freq := range analysis.PairFrequency {
		pairs = append(pairs, pairFreq{pair, freq})
	}
	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].freq > pairs[j].freq
	})
	for i := 0; i < 10 && i < len(pairs); i++ {
		parts := strings.Split(pairs[i].pair, ":")
		if len(parts) == 2 {
			fmt.Printf("   %d. %s ↔ %s: %d times\n", i+1, parts[0], parts[1], pairs[i].freq)
		}
	}

	// Build hypergraph and show current state
	h := reshard.NewHypergraph(records, numShards)
	stats := h.Stats()

	fmt.Printf("\n📐 Hypergraph Structure:\n")
	fmt.Printf("   Vertices (accounts): %d\n", stats.NumVertices)
	fmt.Printf("   Edges (tx patterns): %d\n", stats.NumEdges)
	fmt.Printf("   Current Cut Size:    %d (cross-shard edges)\n", stats.CutSize)

	fmt.Printf("\n📦 Current Shard Distribution:\n")
	for shard := 1; shard <= numShards; shard++ {
		size := stats.PartitionSizes[shard]
		fmt.Printf("   Shard %d: %d accounts\n", shard, size)
	}

	// Estimate improvement potential
	fmt.Printf("\n💡 Optimization Potential:\n")
	fmt.Printf("   If optimized, cross-shard transactions could be reduced.\n")
	fmt.Printf("   Run 'reshard plan' to see the optimal redistribution.\n")

	fmt.Println(strings.Repeat("=", 60))
}

func planCmd(args []string) {
	fs := flag.NewFlagSet("plan", flag.ExitOnError)
	configPath := fs.String("config", "configs/client.json", "Path to client config")
	txlogPath := fs.String("txlog", "data", "Path to transaction log directory")
	outputPath := fs.String("output", "reshard_plan.json", "Output file for plan")
	algorithm := fs.String("algorithm", "fm", "Algorithm: fm (Fiduccia-Mattheyses) or lp (Label Propagation)")
	imbalance := fs.Float64("imbalance", 0.1, "Max allowed imbalance (0.0-1.0)")
	fs.Parse(args)

	if err := loadConfig(*configPath); err != nil {
		fmt.Printf("⚠️  Warning: %v (using defaults)\n", err)
		numShards = 3
		totalAccounts = 9000
		reshard.SetReshardConfig(numShards, totalAccounts)
	}

	fmt.Println("\n🔄 Computing Shard Redistribution Plan...")
	fmt.Printf("   Config:          %s\n", *configPath)
	fmt.Printf("   Transaction Log: %s/txlog-*.json\n", *txlogPath)
	fmt.Printf("   Clusters:        %d\n", numShards)
	fmt.Printf("   Algorithm:       %s\n", *algorithm)
	fmt.Printf("   Max Imbalance:   %.0f%%\n\n", *imbalance*100)

	// Load all transaction logs from all nodes
	records, err := reshard.LoadAllTxLogs(*txlogPath)
	if err != nil {
		fmt.Printf("⚠️  Warning loading logs: %v\n", err)
	}

	if len(records) == 0 {
		fmt.Println("⚠️  No transactions found in log")
		return
	}

	// Run partitioning algorithm
	var result reshard.PartitionResult

	switch *algorithm {
	case "fm":
		cfg := reshard.DefaultPartitionConfig()
		cfg.MaxImbalance = *imbalance
		result = reshard.Partition(records, numShards, cfg)
	case "lp":
		result = reshard.QuickPartition(records, numShards)
	default:
		fmt.Printf("❌ Unknown algorithm: %s\n", *algorithm)
		os.Exit(1)
	}

	// Display results
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("              REDISTRIBUTION PLAN")
	fmt.Println(strings.Repeat("=", 60))

	fmt.Printf("\n📊 Optimization Results:\n")
	fmt.Printf("   Initial Cut Size:  %d\n", result.InitialCutSize)
	fmt.Printf("   Final Cut Size:    %d\n", result.FinalCutSize)
	improvement := float64(result.InitialCutSize-result.FinalCutSize) / float64(result.InitialCutSize) * 100
	if result.InitialCutSize > 0 {
		fmt.Printf("   Improvement:       %.1f%%\n", improvement)
	}
	fmt.Printf("   Iterations:        %d\n", result.Iterations)
	fmt.Printf("   Accounts to Move:  %d\n", result.NumMoves)

	// Show new shard distribution
	fmt.Printf("\n📦 New Shard Distribution:\n")
	sizes := make(map[int]int)
	for _, shard := range result.Partition {
		sizes[shard]++
	}
	for shard := 1; shard <= numShards; shard++ {
		fmt.Printf("   Shard %d: %d accounts\n", shard, sizes[shard])
	}

	// Show sample moves
	if len(result.Moves) > 0 {
		fmt.Printf("\n🚚 Sample Account Moves (first 20):\n")
		count := 0
		for acc, newShard := range result.Moves {
			if count >= 20 {
				fmt.Printf("   ... and %d more\n", len(result.Moves)-20)
				break
			}
			oldShard := shardForAccount(parseAccountID(acc))
			fmt.Printf("   Account %s: Shard %d → Shard %d\n", acc, oldShard, newShard)
			count++
		}
	}

	// Save plan to file
	plan := ReshardPlan{
		Moves:           result.Moves,
		InitialCut:      result.InitialCutSize,
		FinalCut:        result.FinalCutSize,
		Algorithm:       *algorithm,
		NumTransactions: len(records),
		NumShards:       numShards,
		TotalAccounts:   totalAccounts,
	}

	planData, _ := json.MarshalIndent(plan, "", "  ")
	if err := os.WriteFile(*outputPath, planData, 0644); err != nil {
		fmt.Printf("❌ Error saving plan: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\n✅ Plan saved to: %s\n", *outputPath)
	fmt.Printf("   Run 'reshard execute -plan=%s' to apply changes.\n", *outputPath)
	fmt.Println(strings.Repeat("=", 60))
}

func executeCmd(args []string) {
	fs := flag.NewFlagSet("execute", flag.ExitOnError)
	configPath := fs.String("config", "configs/client.json", "Path to client config")
	planPath := fs.String("plan", "reshard_plan.json", "Path to redistribution plan")
	dryRun := fs.Bool("dry-run", false, "Show what would be done without executing")
	fs.Parse(args)

	if err := loadConfig(*configPath); err != nil {
		fmt.Printf("❌ Error loading config: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("\n🚀 Executing Shard Redistribution...")
	fmt.Printf("   Config: %s\n", *configPath)
	fmt.Printf("   Plan:   %s\n\n", *planPath)

	// Load plan
	planData, err := os.ReadFile(*planPath)
	if err != nil {
		fmt.Printf("❌ Error loading plan: %v\n", err)
		os.Exit(1)
	}

	var plan ReshardPlan
	if err := json.Unmarshal(planData, &plan); err != nil {
		fmt.Printf("❌ Error parsing plan: %v\n", err)
		os.Exit(1)
	}

	// Override global settings from plan if specified
	if plan.NumShards > 0 {
		numShards = plan.NumShards
	}
	if plan.TotalAccounts > 0 {
		totalAccounts = plan.TotalAccounts
	}

	fmt.Printf("📋 Plan Summary:\n")
	fmt.Printf("   Accounts to move:       %d\n", len(plan.Moves))
	fmt.Printf("   Expected cut reduction: %d → %d\n", plan.InitialCut, plan.FinalCut)
	fmt.Printf("   Clusters: %d\n", numShards)

	if *dryRun {
		fmt.Println("\n⚠️  DRY RUN - No changes will be made\n")
		for acc, newShard := range plan.Moves {
			oldShard := shardForAccount(parseAccountID(acc))
			fmt.Printf("   (%s, %d, %d)\n", acc, oldShard, newShard)
		}
		return
	}

	// Execute moves
	fmt.Println("\n🚚 Moving accounts...\n")
	successCount := 0
	failCount := 0

	// Sort moves by account for consistent output
	type moveInfo struct {
		account  string
		oldShard int
		newShard int
	}
	var moves []moveInfo
	for account, newShard := range plan.Moves {
		oldShard := shardForAccount(parseAccountID(account))
		moves = append(moves, moveInfo{account, oldShard, newShard})
	}
	sort.Slice(moves, func(i, j int) bool {
		return parseAccountID(moves[i].account) < parseAccountID(moves[j].account)
	})

	for _, m := range moves {
		success := executeMove(m.account, m.oldShard, m.newShard)
		if success {
			fmt.Printf("   (%s, %d, %d) ✓\n", m.account, m.oldShard, m.newShard)
			successCount++
		} else {
			fmt.Printf("   (%s, %d, %d) ✗ FAILED\n", m.account, m.oldShard, m.newShard)
			failCount++
		}
	}

	fmt.Printf("\n✅ Reshard complete: %d successful, %d failed\n", successCount, failCount)
}

// executeMove moves an account from source shard to destination shard
func executeMove(account string, srcShard, dstShard int) bool {
	srcNodes := globalConfig.Clusters[srcShard]
	dstNodes := globalConfig.Clusters[dstShard]

	if len(srcNodes) == 0 || len(dstNodes) == 0 {
		return false
	}

	// Get balance from source
	var balance int64
	var gotBalance bool

	for _, srcAddr := range srcNodes {
		conn, err := grpc.Dial(srcAddr, grpc.WithInsecure())
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := api.NewBankServiceClient(conn).Balance(ctx, &api.BalanceReq{Account: account})
		cancel()
		conn.Close()

		if err == nil && resp.GetOk() {
			balance = resp.GetBalance()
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
		conn, err := grpc.Dial(srcAddr, grpc.WithInsecure())
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := api.NewPaxosReplicaClient(conn).MoveAccountOut(ctx, &api.MoveAccountOutReq{Account: account})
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
		conn, err := grpc.Dial(dstAddr, grpc.WithInsecure())
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := api.NewPaxosReplicaClient(conn).MoveAccountIn(ctx, &api.MoveAccountInReq{
			Account: account,
			Balance: balance,
		})
		cancel()
		conn.Close()

		if err == nil && resp.GetOk() {
			dstSuccessCount++
		}
	}

	return srcSuccessCount > 0 && dstSuccessCount > 0
}

// ReshardPlan holds the redistribution plan.
type ReshardPlan struct {
	Moves           map[string]int `json:"moves"` // account -> new shard
	InitialCut      int            `json:"initial_cut"`
	FinalCut        int            `json:"final_cut"`
	Algorithm       string         `json:"algorithm"`
	NumTransactions int            `json:"num_transactions"`
	NumShards       int            `json:"num_shards"`
	TotalAccounts   int            `json:"total_accounts"`
}

func pct(n, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(n) / float64(total) * 100
}

func parseAccountID(acc string) int {
	id := 0
	for _, c := range acc {
		if c >= '0' && c <= '9' {
			id = id*10 + int(c-'0')
		}
	}
	return id
}
