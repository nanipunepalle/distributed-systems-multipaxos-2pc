package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net"
	"os"

	"google.golang.org/grpc"

	"github.com/nanipunepalle/2pc-nanipunepalle/api"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/paxos"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/reshard"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/shard"
	"github.com/nanipunepalle/2pc-nanipunepalle/pkg/twopc"
)

type NodeConfig struct {
	NodeID        string           `json:"node_id"`
	ClusterID     string           `json:"cluster_id"`
	ShardID       uint32           `json:"shard_id"`
	Addr          string           `json:"addr"`
	InitialLeader bool             `json:"initial_leader"`
	Peers         []paxos.Peer     `json:"peers"`
	AllNodes      []shard.NodeInfo `json:"all_nodes"`
	TotalAccounts int              `json:"total_accounts"`
}

// computeShardRange calculates the account range for a shard based on total shards
func computeShardRange(shardID uint32, numShards int, totalAccounts int) (start, end int) {
	accountsPerShard := totalAccounts / numShards
	start = int((shardID-1))*accountsPerShard + 1
	end = int(shardID) * accountsPerShard
	if int(shardID) == numShards {
		end = totalAccounts
	}
	return start, end
}

// countShards counts unique shards from all_nodes
func countShards(nodes []shard.NodeInfo) int {
	shards := make(map[uint32]bool)
	for _, n := range nodes {
		shards[n.ShardID] = true
	}
	return len(shards)
}

func main() {
	configPath := flag.String("config", "configs/node1.json", "path to node config")
	flag.Parse()

	// ----------------------------------------------------
	// Simple stdout logging (no temp files created)
	// ----------------------------------------------------
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Println("[START] starting node")

	// ----------------------------------------------------
	// Load config
	// ----------------------------------------------------
	var cfg NodeConfig
	data, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("read config: %v", err)
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}

	log.Printf("[BOOT] node_id=%s cluster=%s shard=%d addr=%s",
		cfg.NodeID, cfg.ClusterID, cfg.ShardID, cfg.Addr)

	// ----------------------------------------------------
	// Compute shard range dynamically
	// ----------------------------------------------------
	totalAccounts := cfg.TotalAccounts
	if totalAccounts == 0 {
		totalAccounts = 9000 // Default for backward compatibility
	}
	numShards := countShards(cfg.AllNodes)
	if numShards == 0 {
		numShards = 3 // Fallback default
	}
	shardStart, shardEnd := computeShardRange(cfg.ShardID, numShards, totalAccounts)
	log.Printf("[BOOT] numShards=%d totalAccounts=%d shardRange=[%d,%d]", numShards, totalAccounts, shardStart, shardEnd)

	// ----------------------------------------------------
	// Initialize transaction logger with node-specific file
	// ----------------------------------------------------
	reshard.InitGlobalLogger(cfg.NodeID)

	// ----------------------------------------------------
	// Build shard mapping
	// ----------------------------------------------------
	shardMap := shard.NewMappingFromConfig(cfg.AllNodes)
	log.Printf("[BOOT] shard mapping: %s", shardMap.DebugString())

	// Configure global shard settings
	shard.SetShardConfig(numShards, totalAccounts)

	// ----------------------------------------------------
	// Create Paxos replica
	// ----------------------------------------------------
	replica, err := paxos.NewReplica(paxos.Config{
		NodeID:     cfg.NodeID,
		Addr:       cfg.Addr,
		Peers:      cfg.Peers,
		ShardID:    cfg.ShardID,
		IsLeader:   cfg.InitialLeader,
		ShardMap:   shardMap,
		NumShards:  numShards,
		ShardStart: shardStart,
		ShardEnd:   shardEnd,
	})

	if err != nil {
		log.Fatalf("init replica: %v", err)
	}

	// ----------------------------------------------------
	// 2PC participant
	// ----------------------------------------------------
	participant := twopc.NewParticipant(twopc.Config{
		NodeID:  cfg.NodeID,
		ShardID: cfg.ShardID,
		Replica: replica, // use Paxos to log prepare/commit
		// ShardKV: replica.State(), // underlying KV store
		Logger: log.Default(),
	})

	// ----------------------------------------------------
	// Bank service (client API)
	// ----------------------------------------------------
	// bankSvc := shard.NewBankService(shard.BankConfig{
	// 	NodeID:      cfg.NodeID,
	// 	ShardID:     cfg.ShardID,
	// 	Replica:     replica,
	// 	ShardMap:    shardMap,
	// 	Participant: participant,
	// 	Logger:      log.Default(),
	// })

	// ----------------------------------------------------
	// Bank service (client API) – intra-shard only
	// ----------------------------------------------------
	bankSvc := shard.NewBankService(shard.BankConfig{
		Replica:  replica,
		ShardMap: shardMap,
		Logger:   log.Default(),
	})

	// ----------------------------------------------------
	// Start gRPC server (wire in Gate for failure injection)
	// ----------------------------------------------------
	lis, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	// Use the same Gate that Replica uses for silencing.
	gate := replica.Gate()

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(gate.Unary()),
		grpc.StreamInterceptor(gate.Stream()),
	)

	api.RegisterPaxosReplicaServer(grpcServer, replica)
	api.RegisterTwoPCParticipantServer(grpcServer, participant)
	api.RegisterBankServiceServer(grpcServer, bankSvc)

	log.Printf("[BOOT] gRPC server listening on %s", cfg.Addr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}

	_ = context.Background()
	log.Println("[SHUTDOWN]")
}
