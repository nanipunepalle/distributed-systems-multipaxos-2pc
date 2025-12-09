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
//   go run cmd/reshard/main.go analyze -txlog=data/txlog.json
//   go run cmd/reshard/main.go plan -txlog=data/txlog.json -output=reshard_plan.json
//   go run cmd/reshard/main.go execute -plan=reshard_plan.json

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
)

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
  reshard analyze -txlog=data/txlog.json
  reshard plan -txlog=data/txlog.json -output=plan.json
  reshard execute -plan=plan.json

Flags for 'analyze':
  -txlog string    Path to transaction log file (default: data/txlog.json)

Flags for 'plan':
  -txlog string    Path to transaction log file
  -output string   Output file for redistribution plan
  -algorithm string  Algorithm: "fm" or "lp" (default: fm)
  -imbalance float  Max allowed imbalance (default: 0.1)

Flags for 'execute':
  -plan string     Path to redistribution plan
  -nodes string    Comma-separated node addresses
`)
}

func analyzeCmd(args []string) {
	fs := flag.NewFlagSet("analyze", flag.ExitOnError)
	txlogPath := fs.String("txlog", "data", "Path to transaction log directory")
	fs.Parse(args)

	fmt.Println("\n📊 Analyzing Transaction Log...")
	fmt.Printf("   Source: %s/txlog-*.json\n\n", *txlogPath)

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
	h := reshard.NewHypergraph(records, 3)
	stats := h.Stats()

	fmt.Printf("\n📐 Hypergraph Structure:\n")
	fmt.Printf("   Vertices (accounts): %d\n", stats.NumVertices)
	fmt.Printf("   Edges (tx patterns): %d\n", stats.NumEdges)
	fmt.Printf("   Current Cut Size:    %d (cross-shard edges)\n", stats.CutSize)

	fmt.Printf("\n📦 Current Shard Distribution:\n")
	for shard := 1; shard <= 3; shard++ {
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
	txlogPath := fs.String("txlog", "data", "Path to transaction log directory")
	outputPath := fs.String("output", "reshard_plan.json", "Output file for plan")
	algorithm := fs.String("algorithm", "fm", "Algorithm: fm (Fiduccia-Mattheyses) or lp (Label Propagation)")
	imbalance := fs.Float64("imbalance", 0.1, "Max allowed imbalance (0.0-1.0)")
	fs.Parse(args)

	fmt.Println("\n🔄 Computing Shard Redistribution Plan...")
	fmt.Printf("   Transaction Log: %s/txlog-*.json\n", *txlogPath)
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
		result = reshard.Partition(records, 3, cfg)
	case "lp":
		result = reshard.QuickPartition(records, 3)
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
	for shard := 1; shard <= 3; shard++ {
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
			oldShard := currentShardForAccount(acc)
			fmt.Printf("   Account %s: Shard %d → Shard %d\n", acc, oldShard, newShard)
			count++
		}
	}

	// Save plan to file
	plan := ReshardPlan{
		Moves:          result.Moves,
		InitialCut:     result.InitialCutSize,
		FinalCut:       result.FinalCutSize,
		Algorithm:      *algorithm,
		NumTransactions: len(records),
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
	planPath := fs.String("plan", "reshard_plan.json", "Path to redistribution plan")
	nodesArg := fs.String("nodes", "127.0.0.1:5001,127.0.0.1:5004,127.0.0.1:5007", "Comma-separated node addresses")
	dryRun := fs.Bool("dry-run", false, "Show what would be done without executing")
	fs.Parse(args)

	fmt.Println("\n🚀 Executing Shard Redistribution...")
	fmt.Printf("   Plan: %s\n", *planPath)
	fmt.Printf("   Nodes: %s\n\n", *nodesArg)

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

	fmt.Printf("📋 Plan Summary:\n")
	fmt.Printf("   Accounts to move:   %d\n", len(plan.Moves))
	fmt.Printf("   Expected cut reduction: %d → %d\n", plan.InitialCut, plan.FinalCut)

	if *dryRun {
		fmt.Println("\n⚠️  DRY RUN - No changes will be made")
		for acc, newShard := range plan.Moves {
			oldShard := currentShardForAccount(acc)
			fmt.Printf("   Would move account %s: Shard %d → Shard %d\n", acc, oldShard, newShard)
		}
		return
	}

	// TODO: Implement actual data migration
	// This would involve:
	// 1. Connect to source shard leader
	// 2. Get account balance
	// 3. Delete from source shard
	// 4. Insert into target shard
	// 5. Update shard mapping

	fmt.Println("\n⚠️  Data migration not yet implemented")
	fmt.Println("   The plan has been computed. Manual migration required.")
	fmt.Println("   See the plan file for accounts to move.")

	_ = nodesArg // Will be used when migration is implemented
}

// ReshardPlan holds the redistribution plan.
type ReshardPlan struct {
	Moves           map[string]int `json:"moves"`            // account -> new shard
	InitialCut      int            `json:"initial_cut"`
	FinalCut        int            `json:"final_cut"`
	Algorithm       string         `json:"algorithm"`
	NumTransactions int            `json:"num_transactions"`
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

func pct(n, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(n) / float64(total) * 100
}

func currentShardForAccount(acc string) int {
	id := 0
	for _, c := range acc {
		if c >= '0' && c <= '9' {
			id = id*10 + int(c-'0')
		}
	}
	switch {
	case id >= 1 && id <= 3000:
		return 1
	case id >= 3001 && id <= 6000:
		return 2
	case id >= 6001 && id <= 9000:
		return 3
	default:
		return 1
	}
}
