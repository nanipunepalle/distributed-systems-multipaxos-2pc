package paxos

// Peer is what NodeConfig.Peers uses.
type Peer struct {
	Addr string `json:"addr"`
}

// Config is what cmd/node/main.go passes into NewReplica.
// IMPORTANT: ShardMap is typed as `any` to avoid an import cycle with pkg/shard.
type Config struct {
	NodeID   string
	Addr     string
	Peers    []Peer
	ShardID  uint32
	IsLeader bool
	ShardMap any // currently unused; placeholder for future
}
