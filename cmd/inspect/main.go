package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// ---------------------------------------------
// Client config
// ---------------------------------------------

type ClientConfig struct {
	Clusters map[int][]string `json:"clusters"` // shardID → node addresses
}

// Range-based shard mapping
func shardForID(id int) int {
	switch {
	case id >= 1 && id <= 3000:
		return 1
	case id >= 3001 && id <= 6000:
		return 2
	case id >= 6001 && id <= 9000:
		return 3
	}
	return 0
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.Dial(addr, grpc.WithInsecure())
}

// ---------------------------------------------
// PrintBalance(id)
// ---------------------------------------------

func runPrintBalance(cfg ClientConfig, id int) {
	shard := shardForID(id)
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

	for shard, nodes := range cfg.Clusters {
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

	for shard, nodes := range cfg.Clusters {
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
// MAIN
// ---------------------------------------------

func main() {
	cfgPath := flag.String("client-config", "configs/client.json", "client config JSON")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		fmt.Println("Usage:")
		fmt.Println("  scenario bal <id>")
		fmt.Println("  scenario db")
		fmt.Println("  scenario view")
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
			log.Fatalf("Usage: scenario bal <id>")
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

	default:
		fmt.Println("Unknown command:", cmd)
		fmt.Println("Usage:")
		fmt.Println("  scenario bal <id>")
		fmt.Println("  scenario db")
		fmt.Println("  scenario view")
	}
}
