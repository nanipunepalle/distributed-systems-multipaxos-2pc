// cmd/benchmark/main.go
// SmallBank-style benchmark for the 2PC distributed banking system.
//
// Supports three configurable parameters:
// 1. Read-only vs Read-write transaction ratio
// 2. Intra-shard vs Cross-shard transaction ratio
// 3. Data distribution skewness (uniform to highly skewed via Zipfian)
//
// Usage:
//   go run cmd/benchmark/main.go [flags]
//
// Examples:
//   # Default benchmark (50% read, 50% cross-shard, uniform distribution)
//   go run cmd/benchmark/main.go
//
//   # High read workload with skewed access
//   go run cmd/benchmark/main.go -read-pct=80 -skew=0.9
//
//   # All cross-shard transfers
//   go run cmd/benchmark/main.go -cross-pct=100 -read-pct=0

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

// ClientConfig matches configs/client.json
type ClientConfig struct {
	Bootstrap     []string            `json:"bootstrap"`
	Nodes         map[string]string   `json:"nodes"`
	Clusters      map[string][]string `json:"clusters"`
	TotalAccounts int                 `json:"total_accounts"`
}

// ClusterTopology holds dynamically loaded cluster info
type ClusterTopology struct {
	NumShards      int
	TotalAccounts  int
	ShardRanges    map[int][2]int   // shardID -> [start, end]
	ShardBootstrap map[int]string   // shardID -> leader addr
	ShardNodes     map[int][]string // shardID -> all node addrs
}

func loadTopology(configPath string, totalAccounts int) (*ClusterTopology, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg ClientConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	// Use total_accounts from config if available, otherwise use flag value
	if cfg.TotalAccounts > 0 {
		totalAccounts = cfg.TotalAccounts
	}

	// Build topology from config
	topo := &ClusterTopology{
		TotalAccounts:  totalAccounts,
		ShardRanges:    make(map[int][2]int),
		ShardBootstrap: make(map[int]string),
		ShardNodes:     make(map[int][]string),
	}

	// Parse clusters map (string keys to int)
	for shardStr, nodes := range cfg.Clusters {
		var shardID int
		fmt.Sscanf(shardStr, "%d", &shardID)
		topo.ShardNodes[shardID] = nodes
		// First node in each cluster is the leader (bootstrap)
		if len(nodes) > 0 {
			topo.ShardBootstrap[shardID] = nodes[0]
		}
	}

	// Use bootstrap addresses if available (more accurate)
	for i, addr := range cfg.Bootstrap {
		shardID := i + 1
		topo.ShardBootstrap[shardID] = addr
	}

	topo.NumShards = len(cfg.Clusters)

	// Calculate shard ranges
	accountsPerShard := totalAccounts / topo.NumShards
	for shardID := 1; shardID <= topo.NumShards; shardID++ {
		start := (shardID-1)*accountsPerShard + 1
		end := shardID * accountsPerShard
		if shardID == topo.NumShards {
			end = totalAccounts
		}
		topo.ShardRanges[shardID] = [2]int{start, end}
	}

	return topo, nil
}

// Default topology (3 shards, for backward compatibility when no config file)
var defaultTopology = &ClusterTopology{
	NumShards:     3,
	TotalAccounts: 9000,
	ShardRanges: map[int][2]int{
		1: {1, 3000},
		2: {3001, 6000},
		3: {6001, 9000},
	},
	ShardBootstrap: map[int]string{
		1: "127.0.0.1:5001",
		2: "127.0.0.1:5004",
		3: "127.0.0.1:5007",
	},
	ShardNodes: map[int][]string{
		1: {"127.0.0.1:5001", "127.0.0.1:5002", "127.0.0.1:5003"},
		2: {"127.0.0.1:5004", "127.0.0.1:5005", "127.0.0.1:5006"},
		3: {"127.0.0.1:5007", "127.0.0.1:5008", "127.0.0.1:5009"},
	},
}

// Global topology (set from config or defaults)
var topology = defaultTopology

// Legacy variable names for compatibility
var shardRanges map[int][2]int
var shardBootstrap map[int]string
var shardNodes map[int][]string

// Config holds benchmark configuration
type Config struct {
	// Transaction mix
	ReadPct  float64 // Percentage of read-only (Balance) transactions (0-100)
	CrossPct float64 // Percentage of cross-shard transactions (0-100)

	// Data distribution
	Skewness float64 // Zipfian skewness (0 = uniform, 1 = highly skewed)

	// Workload parameters
	NumTransactions int           // Total number of transactions to run
	Concurrency     int           // Number of concurrent workers
	Duration        time.Duration // Alternative: run for duration instead of count
	WarmupDuration  time.Duration // Warmup period before measurement

	// Transfer amount range
	MinAmount int64
	MaxAmount int64
}

// Stats holds benchmark statistics
type Stats struct {
	mu sync.Mutex

	// Counters
	TotalOps      int64
	SuccessOps    int64
	FailedOps     int64
	ReadOps       int64
	WriteOps      int64
	IntraShardOps int64
	CrossShardOps int64

	// Latencies (in microseconds)
	Latencies []int64

	// Timing
	StartTime time.Time
	EndTime   time.Time
}

func (s *Stats) RecordLatency(d time.Duration) {
	s.mu.Lock()
	s.Latencies = append(s.Latencies, d.Microseconds())
	s.mu.Unlock()
}

func (s *Stats) Report() {
	s.mu.Lock()
	defer s.mu.Unlock()

	duration := s.EndTime.Sub(s.StartTime).Seconds()
	throughput := float64(s.SuccessOps) / duration

	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("                    BENCHMARK RESULTS")
	fmt.Println(strings.Repeat("=", 60))

	fmt.Printf("\nOverall Statistics:\n")
	fmt.Printf("   Duration:          %.2f seconds\n", duration)
	fmt.Printf("   Total Operations:  %d\n", s.TotalOps)
	fmt.Printf("   Throughput:        %.2f ops/sec\n", throughput)

	fmt.Printf("\nTransaction Mix:\n")
	fmt.Printf("   Read (Balance):    %d (%.1f%%)\n", s.ReadOps, pct(s.ReadOps, s.TotalOps))
	fmt.Printf("   Write (Transfer):  %d (%.1f%%)\n", s.WriteOps, pct(s.WriteOps, s.TotalOps))
	fmt.Printf("   Intra-shard:       %d (%.1f%%)\n", s.IntraShardOps, pct(s.IntraShardOps, s.TotalOps))
	fmt.Printf("   Cross-shard:       %d (%.1f%%)\n", s.CrossShardOps, pct(s.CrossShardOps, s.TotalOps))

	if len(s.Latencies) > 0 {
		sort.Slice(s.Latencies, func(i, j int) bool { return s.Latencies[i] < s.Latencies[j] })

		fmt.Printf("\nLatency (successful ops):\n")
		fmt.Printf("   Min:     %s\n", formatLatency(s.Latencies[0]))
		fmt.Printf("   P50:     %s\n", formatLatency(percentile(s.Latencies, 50)))
		fmt.Printf("   P90:     %s\n", formatLatency(percentile(s.Latencies, 90)))
		fmt.Printf("   P99:     %s\n", formatLatency(percentile(s.Latencies, 99)))
		fmt.Printf("   Max:     %s\n", formatLatency(s.Latencies[len(s.Latencies)-1]))
		fmt.Printf("   Avg:     %s\n", formatLatency(avg(s.Latencies)))
	}

	fmt.Println(strings.Repeat("=", 60))
}

func pct(n, total int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(n) / float64(total) * 100
}

func percentile(data []int64, p int) int64 {
	if len(data) == 0 {
		return 0
	}
	idx := int(float64(len(data)-1) * float64(p) / 100)
	return data[idx]
}

func avg(data []int64) int64 {
	if len(data) == 0 {
		return 0
	}
	var sum int64
	for _, v := range data {
		sum += v
	}
	return sum / int64(len(data))
}

func formatLatency(us int64) string {
	if us < 1000 {
		return fmt.Sprintf("%d µs", us)
	} else if us < 1000000 {
		return fmt.Sprintf("%.2f ms", float64(us)/1000)
	}
	return fmt.Sprintf("%.2f s", float64(us)/1000000)
}

// ZipfianGenerator generates account IDs with Zipfian distribution
type ZipfianGenerator struct {
	rng      *rand.Rand
	min, max int
	skewness float64
	zetan    float64
	theta    float64
	alpha    float64
	eta      float64
	items    int
}

func NewZipfianGenerator(min, max int, skewness float64, seed int64) *ZipfianGenerator {
	items := max - min + 1
	theta := skewness

	// Calculate Zipfian constants
	zetan := zeta(items, theta)
	zeta2 := zeta(2, theta)

	alpha := 1.0 / (1.0 - theta)
	eta := (1 - math.Pow(2.0/float64(items), 1-theta)) / (1 - zeta2/zetan)

	return &ZipfianGenerator{
		rng:      rand.New(rand.NewSource(seed)),
		min:      min,
		max:      max,
		skewness: skewness,
		zetan:    zetan,
		theta:    theta,
		alpha:    alpha,
		eta:      eta,
		items:    items,
	}
}

func zeta(n int, theta float64) float64 {
	var sum float64
	for i := 1; i <= n; i++ {
		sum += 1.0 / math.Pow(float64(i), theta)
	}
	return sum
}

func (z *ZipfianGenerator) Next() int {
	if z.skewness == 0 {
		// Uniform distribution
		return z.min + z.rng.Intn(z.items)
	}

	u := z.rng.Float64()
	uz := u * z.zetan

	if uz < 1 {
		return z.min
	}
	if uz < 1+math.Pow(0.5, z.theta) {
		return z.min + 1
	}

	spread := float64(z.items)
	return z.min + int(spread*math.Pow(z.eta*u-z.eta+1, z.alpha))
}

// Benchmark runner
type Benchmark struct {
	cfg   Config
	stats *Stats
	conns map[int]*grpc.ClientConn
	mu    sync.RWMutex

	// Per-shard Zipfian generators
	generators map[int]*ZipfianGenerator

	// For transaction-count mode
	txnCounter int64         // current transaction count
	stopCh     chan struct{} // signal to stop workers
}

func NewBenchmark(cfg Config) *Benchmark {
	return &Benchmark{
		cfg:        cfg,
		stats:      &Stats{},
		conns:      make(map[int]*grpc.ClientConn),
		generators: make(map[int]*ZipfianGenerator),
		stopCh:     make(chan struct{}),
	}
}

func (b *Benchmark) Setup() error {
	fmt.Println("🔧 Setting up benchmark...")

	// Initialize Zipfian generators for each shard
	seed := time.Now().UnixNano()
	for shardID, rng := range shardRanges {
		b.generators[shardID] = NewZipfianGenerator(rng[0], rng[1], b.cfg.Skewness, seed+int64(shardID))
	}

	// Pre-connect to bootstrap nodes
	for shardID, addr := range shardBootstrap {
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("failed to connect to shard %d at %s: %w", shardID, addr, err)
		}
		b.conns[shardID] = conn
	}

	fmt.Printf("   ✓ Connected to %d shards\n", len(b.conns))
	fmt.Printf("   ✓ Initialized workload generators (skewness=%.2f)\n", b.cfg.Skewness)

	return nil
}

func (b *Benchmark) Cleanup() {
	for _, conn := range b.conns {
		conn.Close()
	}
}

func (b *Benchmark) getConnection(shardID int) (*grpc.ClientConn, error) {
	b.mu.RLock()
	conn := b.conns[shardID]
	b.mu.RUnlock()

	if conn != nil {
		return conn, nil
	}

	// Try to connect to any node in the shard
	for _, addr := range shardNodes[shardID] {
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			b.mu.Lock()
			b.conns[shardID] = conn
			b.mu.Unlock()
			return conn, nil
		}
	}

	return nil, fmt.Errorf("cannot connect to shard %d", shardID)
}

func (b *Benchmark) getShardForAccount(account int) int {
	for shardID, rng := range shardRanges {
		if account >= rng[0] && account <= rng[1] {
			return shardID
		}
	}
	return 1 // default
}

// generateTransaction creates a transaction based on configuration
func (b *Benchmark) generateTransaction(rng *rand.Rand) (isRead, isCrossShard bool, sender, receiver int, amount int64) {
	// Decide read vs write
	isRead = rng.Float64()*100 < b.cfg.ReadPct

	// Get number of shards dynamically
	numShards := len(shardRanges)
	if numShards == 0 {
		numShards = 3
	}

	// Pick sender shard and account (with skewness)
	senderShard := rng.Intn(numShards) + 1
	sender = b.generators[senderShard].Next()

	if isRead {
		// For read (Balance), no cross-shard concept - it's a single-account operation
		isCrossShard = false
		return
	}

	// For write (Transfer), decide intra vs cross shard
	// CrossPct applies ONLY to write transactions
	isCrossShard = rng.Float64()*100 < b.cfg.CrossPct

	// For write, pick receiver
	if isCrossShard {
		// Pick a different shard
		receiverShard := senderShard
		for receiverShard == senderShard {
			receiverShard = rng.Intn(numShards) + 1
		}
		receiver = b.generators[receiverShard].Next()
	} else {
		// Same shard, different account
		receiver = b.generators[senderShard].Next()
		// Ensure different account
		for receiver == sender {
			receiver = b.generators[senderShard].Next()
		}
	}

	// Random amount
	amount = b.cfg.MinAmount + rng.Int63n(b.cfg.MaxAmount-b.cfg.MinAmount+1)

	return
}

func (b *Benchmark) executeBalance(ctx context.Context, account int) error {
	shardID := b.getShardForAccount(account)
	conn, err := b.getConnection(shardID)
	if err != nil {
		return err
	}

	client := api.NewBankServiceClient(conn)

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err = client.Balance(ctx, &api.BalanceReq{Account: fmt.Sprintf("%d", account)})
	return err
}

func (b *Benchmark) executeTransfer(ctx context.Context, sender, receiver int, amount int64) error {
	shardID := b.getShardForAccount(sender)

	// Reuse connection from pool
	conn, err := b.getConnection(shardID)
	if err != nil {
		return err
	}

	client := api.NewBankServiceClient(conn)

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	resp, err := client.Transfer(ctx, &api.TransferReq{
		Sender:   fmt.Sprintf("%d", sender),
		Receiver: fmt.Sprintf("%d", receiver),
		Amount:   int32(amount),
	})

	if err != nil {
		return err
	}

	if resp.GetOk() {
		return nil
	}

	// Check if it's an insufficient balance error - treat as success
	// (application-level rejection, not a system failure)
	errMsg := resp.GetErr()
	if strings.Contains(errMsg, "insufficient") || strings.Contains(errMsg, "balance") {
		return nil // Not counted as failure
	}

	// Other transaction failures (system errors)
	return fmt.Errorf("transfer failed: %s", errMsg)
}

func (b *Benchmark) worker(ctx context.Context, wg *sync.WaitGroup, warmup bool) {
	defer wg.Done()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for {
		// Check if we should stop
		select {
		case <-ctx.Done():
			return
		case <-b.stopCh:
			return
		default:
		}

		// For count-based mode (non-warmup), check if we've reached the limit
		if !warmup && b.cfg.NumTransactions > 0 {
			count := atomic.AddInt64(&b.txnCounter, 1)
			if count > int64(b.cfg.NumTransactions) {
				return
			}
		}

		isRead, isCrossShard, sender, receiver, amount := b.generateTransaction(rng)

		start := time.Now()
		var err error

		if isRead {
			err = b.executeBalance(ctx, sender)
		} else {
			err = b.executeTransfer(ctx, sender, receiver, amount)
		}

		elapsed := time.Since(start)

		if !warmup {
			atomic.AddInt64(&b.stats.TotalOps, 1)

			if err == nil {
				atomic.AddInt64(&b.stats.SuccessOps, 1)
				b.stats.RecordLatency(elapsed)
			} else {
				atomic.AddInt64(&b.stats.FailedOps, 1)
			}

			if isRead {
				atomic.AddInt64(&b.stats.ReadOps, 1)
			} else {
				atomic.AddInt64(&b.stats.WriteOps, 1)
			}

			if isCrossShard {
				atomic.AddInt64(&b.stats.CrossShardOps, 1)
			} else {
				atomic.AddInt64(&b.stats.IntraShardOps, 1)
			}
		}
	}
}

func (b *Benchmark) Run() error {
	fmt.Println("\nStarting benchmark...")
	fmt.Printf("   Configuration:\n")
	fmt.Printf("   - Read %%:        %.0f%%\n", b.cfg.ReadPct)
	fmt.Printf("   - Cross-shard %%: %.0f%% (of write transactions)\n", b.cfg.CrossPct)
	fmt.Printf("   - Skewness:      %.2f\n", b.cfg.Skewness)
	fmt.Printf("   - Concurrency:   %d workers\n", b.cfg.Concurrency)
	if b.cfg.NumTransactions > 0 {
		fmt.Printf("   - Transactions:  %d\n", b.cfg.NumTransactions)
	} else {
		fmt.Printf("   - Duration:      %s\n", b.cfg.Duration)
	}

	// Warmup phase
	if b.cfg.WarmupDuration > 0 {
		fmt.Printf("\nWarmup phase (%s)...\n", b.cfg.WarmupDuration)
		ctx, cancel := context.WithTimeout(context.Background(), b.cfg.WarmupDuration)
		var wg sync.WaitGroup
		for i := 0; i < b.cfg.Concurrency; i++ {
			wg.Add(1)
			go b.worker(ctx, &wg, true)
		}
		wg.Wait()
		cancel()
	}

	// Main benchmark phase
	b.stats.StartTime = time.Now()
	b.txnCounter = 0 // reset counter

	var wg sync.WaitGroup

	if b.cfg.NumTransactions > 0 {
		// Count-based mode
		fmt.Printf("\nRunning benchmark (%d transactions)...\n", b.cfg.NumTransactions)

		// Use a long-running context (no timeout)
		ctx := context.Background()
		for i := 0; i < b.cfg.Concurrency; i++ {
			wg.Add(1)
			go b.worker(ctx, &wg, false)
		}
		wg.Wait()
	} else {
		// Duration-based mode
		fmt.Printf("\nRunning benchmark (%s)...\n", b.cfg.Duration)

		ctx, cancel := context.WithTimeout(context.Background(), b.cfg.Duration)
		for i := 0; i < b.cfg.Concurrency; i++ {
			wg.Add(1)
			go b.worker(ctx, &wg, false)
		}
		wg.Wait()
		cancel()
	}

	b.stats.EndTime = time.Now()

	return nil
}

func main() {
	// Parse command line flags
	readPct := flag.Float64("read-pct", 50, "Percentage of read-only (Balance) transactions (0-100)")
	crossPct := flag.Float64("cross-pct", 50, "Percentage of cross-shard transactions out of WRITE transactions (0-100)")
	skewness := flag.Float64("skew", 0, "Data access skewness (0=uniform, 1=highly skewed)")
	concurrency := flag.Int("workers", 10, "Number of concurrent workers")
	duration := flag.Duration("duration", 10*time.Second, "Benchmark duration (ignored if -num-txns is set)")
	numTxns := flag.Int("num-txns", 0, "Total number of transactions to run (0=use duration)")
	warmup := flag.Duration("warmup", 5*time.Second, "Warmup duration before measurement")
	minAmt := flag.Int64("min-amt", 1, "Minimum transfer amount")
	maxAmt := flag.Int64("max-amt", 5, "Maximum transfer amount")
	configPath := flag.String("config", "configs/client.json", "Path to client config file")
	totalAccounts := flag.Int("accounts", 9000, "Total number of accounts")

	flag.Parse()

	// Load cluster topology from config
	topo, err := loadTopology(*configPath, *totalAccounts)
	if err != nil {
		log.Printf("Warning: could not load config from %s: %v, using defaults", *configPath, err)
		topo = defaultTopology
	}

	// Set global topology and legacy variables
	topology = topo
	shardRanges = topo.ShardRanges
	shardBootstrap = topo.ShardBootstrap
	shardNodes = topo.ShardNodes

	// Validate parameters
	if *readPct < 0 || *readPct > 100 {
		log.Fatal("read-pct must be between 0 and 100")
	}
	if *crossPct < 0 || *crossPct > 100 {
		log.Fatal("cross-pct must be between 0 and 100")
	}
	if *skewness < 0 || *skewness > 1 {
		log.Fatal("skew must be between 0 and 1")
	}

	cfg := Config{
		ReadPct:         *readPct,
		CrossPct:        *crossPct,
		Skewness:        *skewness,
		NumTransactions: *numTxns,
		Concurrency:     *concurrency,
		Duration:        *duration,
		WarmupDuration:  *warmup,
		MinAmount:       *minAmt,
		MaxAmount:       *maxAmt,
	}

	fmt.Println("╔════════════════════════════════════════════════════════════╗")
	fmt.Println("║       SmallBank Benchmark for 2PC Banking System           ║")
	fmt.Println("╚════════════════════════════════════════════════════════════╝")
	fmt.Printf("   Topology: %d shards, %d accounts\n", topo.NumShards, topo.TotalAccounts)
	for sid, rng := range topo.ShardRanges {
		fmt.Printf("   Shard %d: accounts %d-%d, leader: %s\n", sid, rng[0], rng[1], topo.ShardBootstrap[sid])
	}

	bench := NewBenchmark(cfg)

	if err := bench.Setup(); err != nil {
		log.Fatalf("Setup failed: %v", err)
	}
	defer bench.Cleanup()

	if err := bench.Run(); err != nil {
		log.Fatalf("Benchmark failed: %v", err)
	}

	bench.stats.Report()
}
