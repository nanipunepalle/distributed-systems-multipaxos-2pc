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
	// Initialize transaction logger with node-specific file
	// ----------------------------------------------------
	reshard.InitGlobalLogger(cfg.NodeID)

	// ----------------------------------------------------
	// Build shard mapping
	// ----------------------------------------------------
	shardMap := shard.NewMappingFromConfig(cfg.AllNodes)
	log.Printf("[BOOT] shard mapping: %s", shardMap.DebugString())

	// ----------------------------------------------------
	// Create Paxos replica
	// ----------------------------------------------------
	replica, err := paxos.NewReplica(paxos.Config{
		NodeID:   cfg.NodeID,
		Addr:     cfg.Addr,
		Peers:    cfg.Peers,
		ShardID:  cfg.ShardID,
		IsLeader: cfg.InitialLeader,
		ShardMap: shardMap,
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
