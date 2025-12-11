package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/grpc"
)

const numClients = 10
const transferTimeout = 4 * time.Second
const maxRetries = 3

// Global consistency level (set via -consistency flag)
var consistencyLevel api.ConsistencyLevel = api.ConsistencyLevel_LINEARIZABLE

type ClientState struct {
	ID       string
	TauBase  int64
	TxnCount int64
}

var clients [numClients]*ClientState

func initClients(setID int) {
	baseTime := time.Now().UnixNano()
	for i := 0; i < numClients; i++ {
		clients[i] = &ClientState{
			ID:       fmt.Sprintf("runner-set%d-c%d", setID, i+1),
			TauBase:  baseTime + int64(i)*1000000,
			TxnCount: 0,
		}
	}
}

func getClientForTxn(txnIndex int) *ClientState {
	clientIdx := txnIndex % numClients
	return clients[clientIdx]
}

func (c *ClientState) NextTau() int64 {
	c.TxnCount++
	return c.TauBase + c.TxnCount
}

type PerformanceStats struct {
	mu             sync.Mutex
	latencies      []time.Duration
	readLatencies  []time.Duration
	writeLatencies []time.Duration
	successCount   int
	failCount      int
	readCount      int
	writeCount     int
	startTime      time.Time
	endTime        time.Time
}

var perfStats = &PerformanceStats{}

func (p *PerformanceStats) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latencies = nil
	p.readLatencies = nil
	p.writeLatencies = nil
	p.successCount = 0
	p.failCount = 0
	p.readCount = 0
	p.writeCount = 0
	p.startTime = time.Time{}
	p.endTime = time.Time{}
}

func (p *PerformanceStats) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.startTime = time.Now()
}

func (p *PerformanceStats) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.endTime = time.Now()
}

func (p *PerformanceStats) RecordRead(latency time.Duration, success bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latencies = append(p.latencies, latency)
	p.readLatencies = append(p.readLatencies, latency)
	p.readCount++
	if success {
		p.successCount++
	} else {
		p.failCount++
	}
}

func (p *PerformanceStats) RecordWrite(latency time.Duration, success bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latencies = append(p.latencies, latency)
	p.writeLatencies = append(p.writeLatencies, latency)
	p.writeCount++
	if success {
		p.successCount++
	} else {
		p.failCount++
	}
}

// Performance prints throughput and latency statistics
func Performance() {
	perfStats.mu.Lock()
	defer perfStats.mu.Unlock()

	if len(perfStats.latencies) == 0 {
		fmt.Println("\n=== Performance ===")
		fmt.Println("No transactions recorded.")
		return
	}

	duration := perfStats.endTime.Sub(perfStats.startTime).Seconds()
	if duration <= 0 {
		duration = 1 // Avoid division by zero
	}

	totalTxns := len(perfStats.latencies)
	throughput := float64(totalTxns) / duration

	// Calculate latency percentiles
	sortedLatencies := make([]time.Duration, len(perfStats.latencies))
	copy(sortedLatencies, perfStats.latencies)
	sort.Slice(sortedLatencies, func(i, j int) bool {
		return sortedLatencies[i] < sortedLatencies[j]
	})

	avgLatency := calcAvgDuration(sortedLatencies)
	p50 := percentileDuration(sortedLatencies, 50)
	p90 := percentileDuration(sortedLatencies, 90)
	p99 := percentileDuration(sortedLatencies, 99)

	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("                     PERFORMANCE")
	fmt.Println(strings.Repeat("=", 60))

	fmt.Printf("\nOverall Statistics:\n")
	fmt.Printf("   Total Duration:    %.2f seconds\n", duration)
	fmt.Printf("   Total Transactions: %d\n", totalTxns)
	fmt.Printf("   Successful:        %d (%.1f%%)\n", perfStats.successCount, pctOf(perfStats.successCount, totalTxns))
	fmt.Printf("   Failed:            %d (%.1f%%)\n", perfStats.failCount, pctOf(perfStats.failCount, totalTxns))
	fmt.Printf("   Throughput:        %.2f txns/sec\n", throughput)

	fmt.Printf("\nTransaction Mix:\n")
	fmt.Printf("   Read (Balance):    %d (%.1f%%)\n", perfStats.readCount, pctOf(perfStats.readCount, totalTxns))
	fmt.Printf("   Write (Transfer):  %d (%.1f%%)\n", perfStats.writeCount, pctOf(perfStats.writeCount, totalTxns))

	fmt.Printf("\nLatency (all transactions):\n")
	fmt.Printf("   Min:     %v\n", sortedLatencies[0])
	fmt.Printf("   P50:     %v\n", p50)
	fmt.Printf("   P90:     %v\n", p90)
	fmt.Printf("   P99:     %v\n", p99)
	fmt.Printf("   Max:     %v\n", sortedLatencies[len(sortedLatencies)-1])
	fmt.Printf("   Avg:     %v\n", avgLatency)

	// Breakdown by type if both exist
	if len(perfStats.readLatencies) > 0 && len(perfStats.writeLatencies) > 0 {
		fmt.Printf("\nRead Latency:\n")
		sortedReads := make([]time.Duration, len(perfStats.readLatencies))
		copy(sortedReads, perfStats.readLatencies)
		sort.Slice(sortedReads, func(i, j int) bool { return sortedReads[i] < sortedReads[j] })
		fmt.Printf("   Avg:     %v\n", calcAvgDuration(sortedReads))
		fmt.Printf("   P99:     %v\n", percentileDuration(sortedReads, 99))

		fmt.Printf("\nWrite Latency:\n")
		sortedWrites := make([]time.Duration, len(perfStats.writeLatencies))
		copy(sortedWrites, perfStats.writeLatencies)
		sort.Slice(sortedWrites, func(i, j int) bool { return sortedWrites[i] < sortedWrites[j] })
		fmt.Printf("   Avg:     %v\n", calcAvgDuration(sortedWrites))
		fmt.Printf("   P99:     %v\n", percentileDuration(sortedWrites, 99))
	}

	fmt.Println(strings.Repeat("=", 60))
}

func pctOf(n, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(n) / float64(total) * 100
}

func calcAvgDuration(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	var sum time.Duration
	for _, v := range d {
		sum += v
	}
	return sum / time.Duration(len(d))
}

func percentileDuration(d []time.Duration, p int) time.Duration {
	if len(d) == 0 {
		return 0
	}
	idx := int(float64(len(d)-1) * float64(p) / 100)
	return d[idx]
}

// ---------------------------
// Client config (same as client)
// ---------------------------

type ClientConfig struct {
	Bootstrap     []string            `json:"bootstrap"`
	ShardMap      map[string]int      `json:"shard_map"`
	Nodes         map[string]string   `json:"nodes"`
	Clusters      map[string][]string `json:"clusters"`
	TotalAccounts int                 `json:"total_accounts"`
}

// shardForAccount returns shard id for a given account.
func shardForAccount(cfg ClientConfig, acc string) int {
	acc = strings.TrimSpace(acc)
	if acc == "" {
		return 0
	}

	// Determine number of shards from config
	numShards := len(cfg.Clusters)
	if numShards == 0 {
		numShards = 3
	}
	totalAccounts := cfg.TotalAccounts
	if totalAccounts == 0 {
		totalAccounts = 9000 // Default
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
func bootstrapForAccount(cfg ClientConfig, acc string) []string {
	shardID := shardForAccount(cfg, acc)
	if shardID <= 0 {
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

// ---------------------------
// CSV parsing helpers
// ---------------------------

type TestRow struct {
	Set       int
	Command   string
	LiveNodes []string
}

func parseLiveNodes(raw string) []string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseTxnCommand(cmd string) (string, string, int32, bool) {
	s := strings.TrimSpace(cmd)
	if !strings.HasPrefix(s, "(") || !strings.HasSuffix(s, ")") {
		return "", "", 0, false
	}
	inner := strings.Trim(s, "()")
	parts := strings.Split(inner, ",")
	if len(parts) != 3 {
		return "", "", 0, false
	}
	from := strings.TrimSpace(parts[0])
	to := strings.TrimSpace(parts[1])
	amtStr := strings.TrimSpace(parts[2])
	v, err := strconv.Atoi(amtStr)
	if err != nil {
		return "", "", 0, false
	}
	return from, to, int32(v), true
}

func parseFailRecover(cmd string) (string, string, bool) {
	s := strings.TrimSpace(cmd)
	if len(s) < 4 {
		return "", "", false
	}
	if !(strings.HasPrefix(s, "F(") || strings.HasPrefix(s, "R(")) {
		return "", "", false
	}
	kind := string(s[0]) // 'F' or 'R'
	inner := strings.TrimPrefix(s, kind+"(")
	inner = strings.TrimSuffix(inner, ")")
	inner = strings.TrimSpace(inner)
	if inner == "" {
		return "", "", false
	}
	return kind, inner, true
}

// parseBalanceQuery parses "(account)" format for read-only balance queries.
func parseBalanceQuery(cmd string) (string, bool) {
	s := strings.TrimSpace(cmd)
	if !strings.HasPrefix(s, "(") || !strings.HasSuffix(s, ")") {
		return "", false
	}
	inner := strings.Trim(s, "()")
	parts := strings.Split(inner, ",")
	// Balance query has exactly 1 part (just the account)
	if len(parts) != 1 {
		return "", false
	}
	account := strings.TrimSpace(parts[0])
	if account == "" {
		return "", false
	}
	return account, true
}

// ---------------------------
// gRPC helpers (BankService)
// ---------------------------

func sendTransferRPC(addr string, req *api.TransferReq) (*api.TransferResp, string, error) {
	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		return nil, "", fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	client := api.NewBankServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), transferTimeout)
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

	// If leader_addr is given and different, redirect
	if resp.LeaderAddr != "" && resp.LeaderAddr != addr {
		return resp, resp.LeaderAddr, nil
	}
	return resp, "", nil
}

func doBalance(cfg ClientConfig, account string) {
	start := time.Now()

	req := &api.BalanceReq{
		Account:     account,
		Consistency: consistencyLevel,
	}

	// Route based on which shard owns this account
	addrs := bootstrapForAccount(cfg, account)
	log.Printf("[BAL] account=%s shard=%d targets=%v consistency=%v",
		account, shardForAccount(cfg, account), addrs, consistencyLevel)

	for _, addr := range addrs {
		resp, redirect, err := sendBalanceRPC(addr, req)
		if err != nil {
			log.Printf("[BAL] error contacting %s: %v, trying next node", addr, err)
			continue
		}

		if redirect != "" {
			log.Printf("[BAL] redirect to leader %s", redirect)
			redirectResp, _, err := sendBalanceRPC(redirect, req)
			if err != nil {
				log.Printf("[BAL] redirect to %s failed: %v, trying next node", redirect, err)
				continue
			}
			resp = redirectResp
		}

		// Print the balance result
		latency := time.Since(start)
		perfStats.RecordRead(latency, true)
		fmt.Printf("PrintBalance(%s); Output: %s : %d\n", account, addr, resp.Balance)
		log.Printf("[BAL] account=%s balance=%d via %s latency=%v", account, resp.Balance, addr, latency)
		return
	}

	latency := time.Since(start)
	perfStats.RecordRead(latency, false)
	log.Printf("[BAL] all bootstrap nodes failed for account %s latency=%v", account, latency)
}

func doTransfer(cfg ClientConfig, clientID string, tau int64, s string, r string, amt int32) {
	start := time.Now()

	req := &api.TransferReq{
		ClientId:    clientID,
		Tau:         tau,
		Sender:      s,
		Receiver:    r,
		Amount:      amt,
		Consistency: consistencyLevel,
	}

	addrs := bootstrapForAccount(cfg, s)
	log.Printf("[XFER] tx=(%s -> %s amt=%d) tau=%d client=%s senderShard=%d targets=%v consistency=%v",
		s, r, amt, tau, clientID, shardForAccount(cfg, s), addrs, consistencyLevel)

	var lastErr string

	// Retry loop with timeout
	for retry := 0; retry < maxRetries; retry++ {
		if retry > 0 {
			log.Printf("[XFER] retry %d/%d for tau=%d client=%s", retry, maxRetries-1, tau, clientID)
		}

		for _, addr := range addrs {
			resp, redirect, err := sendTransferRPC(addr, req)
			if err != nil {
				log.Printf("[XFER] error contacting %s: %v", addr, err)
				lastErr = err.Error()
				// Check if it's a timeout - will retry
				if strings.Contains(err.Error(), "context deadline exceeded") ||
					strings.Contains(err.Error(), "timeout") {
					log.Printf("[XFER] timeout after %v, will retry", transferTimeout)
				}
				continue
			}

			if redirect != "" {
				log.Printf("[XFER] redirect to coordinator %s", redirect)
				resp, _, err = sendTransferRPC(redirect, req)
				if err != nil {
					log.Printf("[XFER] redirect failed: %v", err)
					lastErr = err.Error()
					continue
				}
			}

			if resp.Ok {
				latency := time.Since(start)
				perfStats.RecordWrite(latency, true)
				log.Printf("[XFER] success tx_id=%s via %s latency=%v retries=%d", resp.TxId, addr, latency, retry)
				return
			}

			errMsg := resp.Err
			log.Printf("[XFER] node %s responded with error: %s", addr, errMsg)

			if strings.Contains(errMsg, "not coordinator") ||
				strings.Contains(errMsg, "forward") ||
				strings.Contains(errMsg, "leader") {
				lastErr = errMsg
				continue
			}

			if strings.Contains(errMsg, "insufficient") || strings.Contains(errMsg, "balance") {
				latency := time.Since(start)
				perfStats.RecordWrite(latency, true)
				log.Printf("[XFER] insufficient balance (counted as success): %s latency=%v", errMsg, latency)
				return
			}

			latency := time.Since(start)
			perfStats.RecordWrite(latency, false)
			log.Printf("[XFER] transaction failed: %s latency=%v", errMsg, latency)
			return
		}
	}

	latency := time.Since(start)
	perfStats.RecordWrite(latency, false)
	log.Printf("[XFER] all retries exhausted after %d attempts, last error: %s latency=%v", maxRetries, lastErr, latency)
}

// setNodeSilence calls PaxosReplica.SetSilence(enable) on node ni.
func setNodeSilence(cfg ClientConfig, nodeID string, enable bool) {
	addr, ok := cfg.Nodes[nodeID]
	if !ok {
		log.Printf("[FR] unknown node id %q, skipping", nodeID)
		return
	}

	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		log.Printf("[FR] dial %s (%s) failed: %v", nodeID, addr, err)
		return
	}
	defer conn.Close()

	client := api.NewPaxosReplicaClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = client.SetSilence(ctx, &api.SilenceReq{Enable: enable})
	if err != nil {
		log.Printf("[FR] SetSilence(%s=%v) RPC error: %v", nodeID, enable, err)
		return
	}

	if enable {
		log.Printf("[FR] node %s (%s) FAILED (silenced)", nodeID, addr)
	} else {
		log.Printf("[FR] node %s (%s) RECOVERED (unsilenced)", nodeID, addr)
	}
}

// getAllNodeIDs returns all node IDs from the config (e.g., ["n1", "n2", ..., "n9"])
func getAllNodeIDs(cfg ClientConfig) []string {
	ids := make([]string, 0, len(cfg.Nodes))
	for id := range cfg.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// unsilenceAllNodes recovers all nodes (sets silence=false)
func unsilenceAllNodes(cfg ClientConfig) {
	log.Printf("[SETUP] Unsilencing all nodes...")
	for nodeID := range cfg.Nodes {
		setNodeSilence(cfg, nodeID, false)
	}
}

// resetAllNodes calls ResetNode on all nodes to restore fresh state
func resetAllNodes(cfg ClientConfig) {
	log.Printf("[SETUP] Resetting all nodes to fresh state...")

	for nodeID, addr := range cfg.Nodes {
		var shardID uint32
		if len(nodeID) >= 2 && nodeID[0] == 'n' {
			if num, err := strconv.Atoi(nodeID[1:]); err == nil {
				switch {
				case num >= 1 && num <= 3:
					shardID = 1
				case num >= 4 && num <= 6:
					shardID = 2
				case num >= 7 && num <= 9:
					shardID = 3
				}
			}
		}

		conn, err := grpc.Dial(addr, grpc.WithInsecure())
		if err != nil {
			log.Printf("[RESET] dial %s (%s) failed: %v", nodeID, addr, err)
			continue
		}

		client := api.NewPaxosReplicaClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		resp, err := client.ResetNode(ctx, &api.ResetNodeReq{ShardId: shardID})
		cancel()
		conn.Close()

		if err != nil {
			log.Printf("[RESET] ResetNode(%s) RPC error: %v", nodeID, err)
			continue
		}

		if resp.GetOk() {
			log.Printf("[RESET] node %s (%s) reset to fresh state (shard %d)", nodeID, addr, shardID)
		} else {
			log.Printf("[RESET] node %s (%s) reset failed: %s", nodeID, addr, resp.GetErr())
		}
	}
}

// setupLiveNodes silences nodes NOT in the liveNodes list
func setupLiveNodes(cfg ClientConfig, liveNodes []string) {
	// Create a set of live node IDs for quick lookup
	liveSet := make(map[string]bool)
	for _, n := range liveNodes {
		liveSet[n] = true
	}

	// First, unsilence all nodes
	log.Printf("[SETUP] Resetting all nodes to live state...")
	for nodeID := range cfg.Nodes {
		setNodeSilence(cfg, nodeID, false)
	}

	// Then, silence nodes NOT in the live list
	log.Printf("[SETUP] Silencing nodes not in live list: %v", liveNodes)
	for nodeID := range cfg.Nodes {
		if !liveSet[nodeID] {
			setNodeSilence(cfg, nodeID, true)
		}
	}
}

// ---------------------------
// Main runner
// ---------------------------

// parseConsistencyLevel converts a string to api.ConsistencyLevel
func parseConsistencyLevel(s string) (api.ConsistencyLevel, error) {
	switch strings.ToLower(s) {
	case "linearizable", "lin", "strong":
		return api.ConsistencyLevel_LINEARIZABLE, nil
	case "sequential", "seq":
		return api.ConsistencyLevel_SEQUENTIAL, nil
	case "eventual", "ev", "weak":
		return api.ConsistencyLevel_EVENTUAL, nil
	default:
		return api.ConsistencyLevel_LINEARIZABLE, fmt.Errorf("unknown consistency level: %s (valid: linearizable, sequential, eventual)", s)
	}
}

func main() {
	clientCfgPath := flag.String("client-config", "configs/client.json", "client config json")
	csvPath := flag.String("csv", "tests/input.csv", "test CSV file")
	consistencyFlag := flag.String("consistency", "linearizable", "consistency level: linearizable (default), sequential, eventual")
	flag.Parse()

	// Parse and set consistency level
	var err error
	consistencyLevel, err = parseConsistencyLevel(*consistencyFlag)
	if err != nil {
		log.Fatalf("invalid consistency level: %v", err)
	}
	log.Printf("[CONFIG] Consistency level: %v", consistencyLevel)

	// load client config
	var cfg ClientConfig
	cfgBytes, err := os.ReadFile(*clientCfgPath)
	if err != nil {
		log.Fatalf("read client config: %v", err)
	}
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		log.Fatalf("parse client config: %v", err)
	}

	// open CSV
	f, err := os.Open(*csvPath)
	if err != nil {
		log.Fatalf("open csv: %v", err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.TrimLeadingSpace = true

	records, err := r.ReadAll()
	if err != nil {
		log.Fatalf("read csv: %v", err)
	}
	if len(records) <= 1 {
		log.Fatalf("csv has no data rows")
	}

	sets := make(map[int][]TestRow)

	var lastSet int
	var lastLive []string

	for i, rec := range records {
		if i == 0 {
			continue // header
		}
		if len(rec) == 0 {
			continue
		}

		// ----- Set Number -----
		var setNum int
		rawSet := ""
		if len(rec) >= 1 {
			rawSet = strings.TrimSpace(rec[0])
		}
		if rawSet == "" {
			if lastSet == 0 {
				log.Fatalf("row %d: empty set number before any previous set", i+1)
			}
			setNum = lastSet
		} else {
			v, err := strconv.Atoi(rawSet)
			if err != nil {
				log.Fatalf("row %d: bad set number %q: %v", i+1, rawSet, err)
			}
			setNum = v
			lastSet = v
		}

		// ----- Command (required) -----
		if len(rec) < 2 {
			log.Fatalf("row %d: missing command column", i+1)
		}
		cmd := strings.TrimSpace(rec[1])
		if cmd == "" {
			// completely empty row → skip
			continue
		}

		// ----- Live Nodes (inherit if empty or missing) -----
		var live []string
		if len(rec) >= 3 {
			rawLive := strings.TrimSpace(rec[2])
			if rawLive != "" {
				live = parseLiveNodes(rawLive)
				lastLive = append([]string(nil), live...)
			} else {
				if lastLive == nil {
					log.Fatalf("row %d: empty Live Nodes with no previous value to inherit", i+1)
				}
				live = append([]string(nil), lastLive...)
			}
		} else {
			if lastLive == nil {
				log.Fatalf("row %d: missing Live Nodes with no previous value to inherit", i+1)
			}
			live = append([]string(nil), lastLive...)
		}

		sets[setNum] = append(sets[setNum], TestRow{
			Set:       setNum,
			Command:   cmd,
			LiveNodes: live,
		})
	}

	// sort set numbers
	setNums := make([]int, 0, len(sets))
	for s := range sets {
		setNums = append(setNums, s)
	}
	sort.Ints(setNums)

	reader := bufio.NewReader(os.Stdin)

	for _, set := range setNums {
		rows := sets[set]
		fmt.Printf("\n=== Test Set %d ===\n", set)
		fmt.Printf("Commands:\n")
		for _, row := range rows {
			fmt.Printf("  %s\n", row.Command)
		}
		fmt.Printf("Live nodes: %v\n", rows[0].LiveNodes)

		// prompt user
		skipSet := false
		for {
			fmt.Printf("Process set %d? [y=run, s=skip, q=quit]: ", set)
			line, _ := reader.ReadString('\n')
			line = strings.TrimSpace(line)
			if line == "s" {
				fmt.Printf("Skipping set %d\n", set)
				skipSet = true
				break
			}
			if line == "q" {
				fmt.Println("Quitting.")
				return
			}
			if line == "y" {
				break
			}
			fmt.Println("Please enter y, s, or q.")
		}
		if skipSet {
			continue
		}

		fmt.Printf("\n*** Resetting all nodes to fresh state before running set %d...\n", set)
		resetAllNodes(cfg)

		// Setup live nodes for this set:
		liveNodes := rows[0].LiveNodes
		setupLiveNodes(cfg, liveNodes)

		// Reset and start performance tracking for this set
		perfStats.Reset()
		perfStats.Start()

		// Initialize 10 clients for round-robin
		initClients(set)

		// Execute commands in order with round-robin client assignment
		txnIndex := 0
		for idx, row := range rows {
			cmd := row.Command
			fmt.Printf("[SET %d] Command %d: %s\n", set, idx+1, cmd)

			// Try failure/recovery first (F(n_i) or R(n_i))
			if kind, nodeID, ok := parseFailRecover(cmd); ok {
				if kind == "F" {
					setNodeSilence(cfg, nodeID, true)
				} else {
					setNodeSilence(cfg, nodeID, false)
				}
				continue
			}

			from, to, amt, ok := parseTxnCommand(cmd)
			if ok {
				// Round-robin: txn 0->client0, txn 1->client1, ..., txn 10->client0
				client := getClientForTxn(txnIndex)
				tau := client.NextTau()
				log.Printf("[CLIENT] txn %d assigned to %s (tau=%d)", txnIndex+1, client.ID, tau)
				doTransfer(cfg, client.ID, tau, from, to, amt)
				txnIndex++
				continue
			}

			if account, ok := parseBalanceQuery(cmd); ok {
				doBalance(cfg, account)
				continue
			}

			fmt.Printf("[SET %d] WARNING: could not parse command: %s\n", set, cmd)
		}

		perfStats.Stop()
		Performance()
	}

	fmt.Println("\nAll sets processed.")
}
