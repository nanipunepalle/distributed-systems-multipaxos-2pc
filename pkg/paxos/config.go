package paxos

// Peer is what NodeConfig.Peers uses.
type Peer struct {
	Addr string `json:"addr"`
}

type Config struct {
	NodeID     string
	Addr       string
	Peers      []Peer
	ShardID    uint32
	IsLeader   bool
	ShardMap   any // currently unused; placeholder for future
	NumShards  int // total number of shards in the system
	ShardStart int // first account ID in this shard
	ShardEnd   int // last account ID in this shard
}

// ShardRangeFromConfig returns the account range for this node's shard
func (c *Config) ShardRangeFromConfig() (start, end int) {
	return c.ShardStart, c.ShardEnd
}
