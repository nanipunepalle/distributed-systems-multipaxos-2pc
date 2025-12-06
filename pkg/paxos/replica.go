// pkg/paxos/replica.go
package paxos

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

type Slot struct {
	B         *api.Ballot
	Val       []byte
	Accepted  bool
	Committed bool
	Executed  bool
}

type ViewRecord struct {
	When       time.Time
	B          *api.Ballot
	LeaderAddr string
	Entries    []*api.LogEntry
}

type queuedReq struct {
	ctx    context.Context
	cr     *api.ClientReq
	respCh chan *api.ClientResp
}

type Replica struct {
	api.UnimplementedPaxosReplicaServer

	id    string
	addr  string
	peers []string

	shardID uint32

	mu sync.Mutex

	promised *api.Ballot

	leaderBallot *api.Ballot
	leaderAddr   string

	appliedTaus map[int64]bool
	accounts    map[string]int64

	modifiedAccounts map[string]bool
	locks2PC         map[string]*lockEntry

	clients map[string]api.PaxosReplicaClient

	store *diskStore

	log         map[uint64]*Slot
	commitIdx   uint64
	nextSeq     uint64
	viewHistory []ViewRecord

	lastReplyTau map[string]int64
	replyCache   map[string]*api.ClientResp

	silenced bool
	gate     *Gate
	reqQ     chan *queuedReq

	electionTO   time.Duration
	pendingReqs  map[int64]struct{}
	timerCancel  context.CancelFunc
	timerRunning bool

	lastCkptN  uint64
	ckptPeriod uint64
}

// -------------- 2PC support types --------------

type TwoPCPhase int32

const (
	TwoPCPhasePrepare TwoPCPhase = 1
	TwoPCPhaseCommit  TwoPCPhase = 2
	TwoPCPhaseAbort   TwoPCPhase = 3
)

type TwoPCTx struct {
	TxID     string
	Sender   string
	Receiver string
	Amount   int64
	Phase    TwoPCPhase
}

type lockEntry struct {
	sender   string
	receiver string
	amount   int64
}

func newReplicaCore(id, addr string, peers []string, dataDir string, gate *Gate) *Replica {
	r := &Replica{
		id:               id,
		addr:             addr,
		peers:            filterOut(peers, addr),
		appliedTaus:      make(map[int64]bool),
		clients:          make(map[string]api.PaxosReplicaClient),
		store:            newDiskStore(dataDir),
		gate:             gate,
		electionTO:       3000 * time.Millisecond,
		pendingReqs:      make(map[int64]struct{}),
		commitIdx:        0,
		nextSeq:          1,
		viewHistory:      make([]ViewRecord, 0, 64),
		lastReplyTau:     make(map[string]int64),
		replyCache:       make(map[string]*api.ClientResp),
		ckptPeriod:       5,
		lastCkptN:        0,
		log:              make(map[uint64]*Slot),
		modifiedAccounts: make(map[string]bool),
		locks2PC:         make(map[string]*lockEntry),
	}

	if prom, logmap, err := r.store.LoadState(); err == nil {
		r.promised = prom
		r.log = logmap
		lg("BOOT", r.id, "evt", "state_loaded",
			"promised", fmtBallot(r.promised),
			"slots", len(r.log), "commitIdx", r.commitIdx, "nextSeq", r.nextSeq)
	} else {
		lg("BOOT", r.id, "evt", "state_load_err", "err", err)
	}

	if leaderAddr, ok := r.resolveLeader(); ok {
		r.leaderAddr = leaderAddr
	}

	return r
}

func (r *Replica) Gate() *Gate {
	return r.gate
}

func NewReplica(cfg Config) (*Replica, error) {
	// Convert []Peer → []string
	peerAddrs := make([]string, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		if p.Addr != "" {
			peerAddrs = append(peerAddrs, p.Addr)
		}
	}

	// Simple data dir choice; you can tweak this.
	dataDir := fmt.Sprintf("data/data-%s-%d", cfg.NodeID, cfg.ShardID)

	gate := NewGate()

	r := newReplicaCore(cfg.NodeID, cfg.Addr, peerAddrs, dataDir, gate)

	r.accounts = initialAccountsForShard(cfg.ShardID)

	// Optionally remember shardID in Replica if you want:
	r.shardID = cfg.ShardID

	if cfg.IsLeader {
		r.mu.Lock()
		defer r.mu.Unlock()

		// If there is no meaningful ballot loaded from disk,
		// give ourselves a starting ballot and mark as leader.
		if r.promised == nil || r.promised.GetN() == 0 {
			b := &api.Ballot{N: 1, Id: cfg.NodeID}
			r.promised = b
			r.leaderBallot = b
			r.leaderAddr = cfg.Addr

			_ = r.store.SaveState(r.promised, nil)

			lg("BOOT", r.id,
				"evt", "initial_leader",
				"b", fmtBallot(b),
				"addr", r.leaderAddr)
		}
	}

	return r, nil
}

func filterOut(ss []string, self string) []string {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if strings.TrimSpace(s) == "" || s == self {
			continue
		}
		out = append(out, s)
	}
	return out
}

func decodeB64(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}

func (r *Replica) DialPeers() {
	for _, p := range r.peers {
		go func(addr string) {
			start := time.Now()
			conn, err := grpc.Dial(addr,
				grpc.WithInsecure(),
				grpc.WithBlock(),
				grpc.WithTimeout(1500*time.Millisecond))
			lat := time.Since(start).Milliseconds()
			if err != nil {
				lg("NET", r.id, "evt", "dial_fail", "peer", addr, "err", err, "lat_ms", lat)
				return
			}
			r.mu.Lock()
			r.clients[addr] = api.NewPaxosReplicaClient(conn)
			r.mu.Unlock()
			lg("NET", r.id, "evt", "dial_ok", "peer", addr, "lat_ms", lat)
		}(p)
	}
}

func (r *Replica) totalReplicas() int { return len(r.peers) + 1 }

func (r *Replica) selfBallotBumpLocked() *api.Ballot {
	n := r.promised.GetN() + 1
	b := &api.Ballot{N: n, Id: r.id}
	r.promised = b
	_ = r.store.SaveState(r.promised, nil)
	lg("PREPARE", r.id, "evt", "bump_ballot", "b", fmtBallot(b))
	return b
}

func (r *Replica) okResp(clientID string, tau int64, leader string, res string) *api.ClientResp {
	return &api.ClientResp{ClientId: clientID, Tau: tau, Ok: true, LeaderAddr: leader, Res: res}
}
func (r *Replica) errResp(clientID string, tau int64, err, leader string) *api.ClientResp {
	return &api.ClientResp{ClientId: clientID, Tau: tau, Ok: false, Err: err, LeaderAddr: leader}
}

func (r *Replica) applyOnceLocked(cr *api.ClientReq, s uint64) {
	tau := cr.GetTau()
	cid := cr.GetClientId()

	if r.appliedTaus[tau] {
		return
	}

	from := cr.GetTx().GetSender()
	to := cr.GetTx().GetReceiver()
	amt := cr.GetTx().GetAmount()

	var success bool
	fromBal := r.accounts[from]
	if fromBal >= int64(amt) {
		r.accounts[from] = fromBal - int64(amt)
		r.accounts[to] = r.accounts[to] + int64(amt)
		success = true
	} else {
		success = false
	}

	if slot, ok := r.log[s]; ok && slot != nil {
		slot.Executed = true
	}
	r.appliedTaus[tau] = true

	lg("EXECUTE", r.id, "evt", "slot_execution", "s", s, "executed", r.log[s].Executed)

	resp := r.okResp(cid, tau, r.leaderAddr, func() string {
		if success {
			return "success"
		}
		return "insufficient funds"
	}())

	r.lastReplyTau[cid] = tau
	r.replyCache[cid] = resp

	delete(r.pendingReqs, tau)
	if len(r.pendingReqs) == 0 {
		r.stopElectionTimerLocked()
	}
}

func (r *Replica) getPeerClient(addr string) (api.PaxosReplicaClient, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cl, ok := r.clients[addr]
	if !ok {
		lg("NET", r.id, "evt", "client_stub_missing", "peer", addr)
	}
	return cl, ok
}

func (r *Replica) ensurePeerClient(addr string) (api.PaxosReplicaClient, bool) {
	r.mu.Lock()
	cl, ok := r.clients[addr]
	r.mu.Unlock()
	if ok {
		return cl, true
	}
	conn, err := grpc.Dial(addr,
		grpc.WithInsecure(),
		grpc.WithBlock(),
		grpc.WithTimeout(1200*time.Millisecond))
	if err != nil {
		lg("NET", r.id, "evt", "lazy_dial_fail", "peer", addr, "err", err)
		return nil, false
	}
	newCl := api.NewPaxosReplicaClient(conn)
	r.mu.Lock()
	r.clients[addr] = newCl
	r.mu.Unlock()
	lg("NET", r.id, "evt", "lazy_dial_ok", "peer", addr)
	return newCl, true
}

func (r *Replica) advanceApplyLocked() {
	for {
		s := r.commitIdx + 1
		slot, ok := r.log[s]
		if !ok || !slot.Committed {
			break
		}

		if !slot.Executed {
			if len(slot.Val) > 0 {
				if cr, err := unmarshalVal(slot.Val); err == nil {
					r.applyOnceLocked(cr, s)
				}
			}
			slot.Executed = true
		}
		r.commitIdx = s
	}
}

func (r *Replica) resolveLeader() (string, bool) {
	r.mu.Lock()
	if r.leaderAddr != "" {
		a := r.leaderAddr
		r.mu.Unlock()
		return a, true
	}
	peers := append([]string{r.addr}, r.peers...)
	r.mu.Unlock()

	for _, p := range peers {
		cl, ok := r.ensurePeerClient(p)
		if !ok {
			continue
		}
		resp, err := cl.FetchLeader(context.Background(), &emptypb.Empty{})
		if err != nil {
			continue
		}
		r.leaderAddr = resp.GetLeaderAddr()
		return r.leaderAddr, true
	}
	return "", false
}

func (r *Replica) IsSilenced() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.silenced
}

func (r *Replica) SetSilence(ctx context.Context, req *api.SilenceReq) (*emptypb.Empty, error) {
	r.mu.Lock()
	prev := r.silenced
	r.silenced = req.GetEnable()
	r.gate.SetSilenced(req.GetEnable())
	if r.silenced {
		r.leaderAddr = ""
	}
	r.mu.Unlock()

	if prev != r.silenced {
		lg("CTRL", r.id, "evt", "silence_changed", "silenced", r.silenced)
	}
	return &emptypb.Empty{}, nil
}

func (r *Replica) upsertSlotLocked(s uint64) *Slot {
	sl := r.log[s]
	if sl == nil {
		sl = &Slot{}
		r.log[s] = sl
	}
	return sl
}

func (r *Replica) startElectionTimerLocked() {
	if r.timerRunning || r.silenced || r.electionTO <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.timerCancel = cancel
	r.timerRunning = true

	to := r.electionTO
	lg("ELECT", r.id, "evt", "timer_start", "timeout_ms", int(to.Milliseconds()))

	go func() {
		t := time.NewTimer(to)
		defer t.Stop()
		select {
		case <-t.C:
			r.onElectionTimeout()
		case <-ctx.Done():
			return
		}
	}()
}

func (r *Replica) stopElectionTimerLocked() {
	if !r.timerRunning {
		return
	}
	if r.timerCancel != nil {
		r.timerCancel()
	}
	r.timerCancel = nil
	r.timerRunning = false
	lg("ELECT", r.id, "evt", "timer_stop")
}

func (r *Replica) onElectionTimeout() {
	r.mu.Lock()
	waiting := len(r.pendingReqs) > 0 && !r.silenced
	r.mu.Unlock()

	if !waiting {
		lg("ELECT", r.id, "evt", "timeout_no_waiting")
		r.mu.Lock()
		r.stopElectionTimerLocked()
		r.mu.Unlock()
		return
	}

	lg("ELECT", r.id, "evt", "timeout_fire")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = r.tryBecomeLeader(ctx)
	cancel()

	r.mu.Lock()
	defer r.mu.Unlock()
	r.timerRunning = false
	if len(r.pendingReqs) > 0 && !r.silenced {
		r.startElectionTimerLocked()
	} else {
		r.stopElectionTimerLocked()
	}
}

func (r *Replica) tryBecomeLeader(ctx context.Context) error {
	b, quorum := r.prepareRoundNew(ctx)
	if b == nil {
		lg("ELECT", r.id, "evt", "prepare_no_quorum")
		return fmt.Errorf("no quorum")
	}
	ok, entries := r.installAndBroadcastNewView(ctx, b, quorum)
	if !ok {
		lg("ELECT", r.id, "evt", "newview_no_quorum")
		return fmt.Errorf("new-view no quorum")
	}
	if err := r.recoverView(ctx, b, entries); err != nil {
		lg("ELECT", r.id, "evt", "recover_err", "err", err)
		return err
	}
	r.mu.Lock()
	r.leaderBallot = b
	r.leaderAddr = r.addr
	r.mu.Unlock()
	lg("ELECT", r.id, "evt", "became_leader", "b", fmtBallot(b), "addr", r.addr)
	return nil
}

func (r *Replica) Addr() string {
	return r.addr
}

// For now we’re in “single logical shard” land.
// Later we can wire this from config.
func (r *Replica) ShardID() uint32 {
	return r.shardID
}

// initialAccountsForShard builds the initial KV state for a given shard.
// All accounts start with 10 units.
// Shard 1: 1..3000
// Shard 2: 3001..6000
// Shard 3: 6001..9000
func initialAccountsForShard(shardID uint32) map[string]int64 {
	const initBal int64 = 10
	accounts := make(map[string]int64)

	var start, end int
	switch shardID {
	case 1:
		start, end = 1, 3000
	case 2:
		start, end = 3001, 6000
	case 3:
		start, end = 6001, 9000
	default:
		// Unknown shard -> empty (you can log or panic if you prefer)
		return accounts
	}

	for i := start; i <= end; i++ {
		key := strconv.Itoa(i)
		accounts[key] = initBal
	}
	return accounts
}

func (r *Replica) SetShardRange(ctx context.Context, req *api.ShardRange) (*emptypb.Empty, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// shardID := req.GetShardId()
	start := int(req.GetStart())
	end := int(req.GetEnd())

	// Super simple: drop existing accounts and re-init range with 10 units.
	// (In a real resharding protocol you'd migrate balances, not reset.)
	r.accounts = make(map[string]int64)
	const initBal int64 = 10

	for i := start; i <= end; i++ {
		key := strconv.Itoa(i)
		r.accounts[key] = initBal
	}

	// You might also want to clear log or checkpoint here, depending on how
	// “fresh” you want the node to be.
	return &emptypb.Empty{}, nil
}

// Run2PCPrepare is called by the local TwoPCParticipant when we receive PrepareTx.
// It checks for conflicting locks + sufficient balance and installs a lock.
func (r *Replica) Run2PCPrepare(ctx context.Context, tx *TwoPCTx) error {
	if tx.Phase != TwoPCPhasePrepare {
		return fmt.Errorf("Run2PCPrepare: expected PREPARE phase")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// 1) Check for conflicts with existing locks.
	for _, ent := range r.locks2PC {
		if ent.sender == tx.Sender || ent.receiver == tx.Sender ||
			ent.sender == tx.Receiver || ent.receiver == tx.Receiver {
			return fmt.Errorf("record locked by another tx")
		}
	}

	// 2) Check sender balance.
	// fromBal := r.accounts[tx.Sender]
	// if fromBal < tx.Amount {
	// 	return fmt.Errorf("insufficient funds")
	// }

	// 3) Install lock & stage the operation (no balance change yet).
	r.locks2PC[tx.TxID] = &lockEntry{
		sender:   tx.Sender,
		receiver: tx.Receiver,
		amount:   tx.Amount,
	}

	return nil
}

// Run2PCDecide applies COMMIT/ABORT for a prepared 2PC tx.
func (r *Replica) Run2PCDecide(ctx context.Context, tx *TwoPCTx) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	ent, ok := r.locks2PC[tx.TxID]
	if !ok {
		// Already applied or unknown tx; treat as no-op.
		return nil
	}

	switch tx.Phase {
	case TwoPCPhaseCommit:
		// Apply staged transfer atomically.
		if r.accounts[ent.sender] < ent.amount {
			delete(r.locks2PC, tx.TxID)
			return fmt.Errorf("commit with insufficient funds")
		}
		r.accounts[ent.sender] -= ent.amount
		r.accounts[ent.receiver] += ent.amount

		// mark as modified for PrintDB.
		r.modifiedAccounts[ent.sender] = true
		r.modifiedAccounts[ent.receiver] = true

	case TwoPCPhaseAbort:
		// Do nothing to balances; just release lock.
	default:
		return fmt.Errorf("Run2PCDecide: unexpected phase %v", tx.Phase)
	}

	delete(r.locks2PC, tx.TxID)
	return nil
}
