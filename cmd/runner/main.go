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
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/grpc"
)

// ---------------------------
// Client config (same as client)
// ---------------------------

type ClientConfig struct {
	Bootstrap []string          `json:"bootstrap"` // e.g. [leader shard1, leader shard2, leader shard3]
	ShardMap  map[string]int    `json:"shard_map"` // account→shard (or prefix→shard)
	Nodes     map[string]string `json:"nodes"`     // nodeID ("n1") -> addr ("localhost:9001")
}

// shardForAccount returns shard id for a given account.
// Primary mode: numeric IDs with fixed ranges, per project spec:
//
//	Shard 1: 1..3000
//	Shard 2: 3001..6000
//	Shard 3: 6001..9000
//
// Fallback: if account is non-numeric, use cfg.ShardMap (for small tests).
func shardForAccount(cfg ClientConfig, acc string) int {
	acc = strings.TrimSpace(acc)
	if acc == "" {
		return 0
	}

	// --- Primary path: numeric id ---
	if id, err := strconv.Atoi(acc); err == nil {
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

// bootstrapForAccount returns a slice of addresses where the first element
// is the preferred bootstrap for that account's shard (if known),
// followed by the remaining bootstraps as fallback.
func bootstrapForAccount(cfg ClientConfig, acc string) []string {
	shardID := shardForAccount(cfg, acc)
	if shardID <= 0 || shardID > len(cfg.Bootstrap) {
		// unknown shard or out of range → just use all bootstrap nodes as-is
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

// returns (sender, receiver, amount, ok)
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

// returns (kind, nodeID, ok) where kind is "F" or "R"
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

func doTransfer(cfg ClientConfig, clientID string, tau int64, s string, r string, amt int32) {
	req := &api.TransferReq{
		ClientId: clientID,
		Tau:      tau,
		Sender:   s,
		Receiver: r,
		Amount:   amt,
	}

	// route based on sender's shard (coordinator shard)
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

// ---------------------------
// Failure / recovery helpers
// ---------------------------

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

// ---------------------------
// Main runner
// ---------------------------

func main() {
	clientCfgPath := flag.String("client-config", "configs/client.json", "client config json")
	csvPath := flag.String("csv", "tests/input.csv", "test CSV file")
	flag.Parse()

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

	// parse rows (skip header); support blank Set / LiveNodes cells that inherit previous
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

		// "Flush" system state by asking user to reset nodes / data dirs, then hit Enter.
		fmt.Printf("\n*** IMPORTANT: Please reset cluster state (kill/restart nodes, clear data dirs) BEFORE running set %d.\n", set)
		fmt.Printf("Press Enter when ready to continue... ")
		_, _ = reader.ReadString('\n')

		// Execute commands in order
		clientID := fmt.Sprintf("runner-set%d", set)
		for idx, row := range rows {
			cmd := row.Command
			fmt.Printf("[SET %d] Command %d: %s\n", set, idx+1, cmd)

			// Try failure/recovery
			if kind, nodeID, ok := parseFailRecover(cmd); ok {
				if kind == "F" {
					setNodeSilence(cfg, nodeID, true)
				} else {
					setNodeSilence(cfg, nodeID, false)
				}
				continue
			}

			// Try transaction
			from, to, amt, ok := parseTxnCommand(cmd)
			if !ok {
				fmt.Printf("[SET %d] WARNING: could not parse command: %s\n", set, cmd)
				continue
			}

			tau := time.Now().UnixNano()
			doTransfer(cfg, clientID, tau, from, to, amt)
		}
	}

	fmt.Println("\nAll sets processed.")
}
