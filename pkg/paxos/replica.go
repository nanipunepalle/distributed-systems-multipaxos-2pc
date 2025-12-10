// pkg/paxos/replica.go
package paxos

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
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

	shardID    uint32
	numShards  int // total number of shards
	shardStart int // first account ID in this shard
	shardEnd   int // last account ID in this shard

	mu sync.Mutex

	promised *api.Ballot

	leaderBallot *api.Ballot
	leaderAddr   string

	appliedTaus map[int64]bool
	accStore    *AccountStore // bbolt-based persistent account storage

	modifiedAccounts map[string]bool
	locks2PC         map[string]*lockEntry
	wal              map[string]*WALEntry // Write-Ahead Log for 2PC rollback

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
	sender     string
	receiver   string
	amount     int64
	prepareSeq uint64 // Sequence number used for PREPARE (for P/C same-seq protocol)
}

// WALEntry stores the original state before a 2PC transaction for rollback.
// Written during PREPARE phase, used during ABORT phase, cleared on COMMIT.
type WALEntry struct {
	TxID         string
	Sender       string
	Receiver     string
	Amount       int64
	OldSenderBal int64 // Balance before transaction (for rollback)
	OldRecvBal   int64 // Balance before transaction (for rollback)
	HasSender    bool  // True if this replica owns the sender account
	HasReceiver  bool  // True if this replica owns the receiver account
}

// Magic prefix to identify 2PC log entries (vs normal ClientReq)
const twoPCMagicPrefix = "2PC:"

// TwoPCLogEntry is what gets serialized into the Paxos log for 2PC operations.
// Per protocol: PREPARE and COMMIT use the same sequence number 's', distinguished by Phase (P/C marker).
type TwoPCLogEntry struct {
	TxID       string     `json:"tx_id"`
	Sender     string     `json:"sender"`
	Receiver   string     `json:"receiver"`
	Amount     int64      `json:"amount"`
	Phase      TwoPCPhase `json:"phase"`
	PrepareSeq uint64     `json:"prepare_seq"` // Sequence number 's' from PREPARE phase (same for COMMIT)
}

// marshal2PCEntry serializes a 2PC log entry with a magic prefix.
func marshal2PCEntry(entry *TwoPCLogEntry) []byte {
	data, _ := json.Marshal(entry)
	return append([]byte(twoPCMagicPrefix), data...)
}

// unmarshal2PCEntry checks if the bytes are a 2PC entry and deserializes it.
// Returns nil if not a 2PC entry.
func unmarshal2PCEntry(b []byte) *TwoPCLogEntry {
	if len(b) <= len(twoPCMagicPrefix) {
		return nil
	}
	if string(b[:len(twoPCMagicPrefix)]) != twoPCMagicPrefix {
		return nil
	}
	var entry TwoPCLogEntry
	if err := json.Unmarshal(b[len(twoPCMagicPrefix):], &entry); err != nil {
		return nil
	}
	return &entry
}

// is2PCEntry checks if the log value is a 2PC entry.
func is2PCEntry(b []byte) bool {
	return len(b) > len(twoPCMagicPrefix) && string(b[:len(twoPCMagicPrefix)]) == twoPCMagicPrefix
}

func newReplicaCore(id, addr string, peers []string, dataDir string, gate *Gate) *Replica {
	// Initialize bbolt account store
	accStore, err := NewAccountStore(dataDir, id)
	if err != nil {
		lg("BOOT", id, "evt", "account_store_error", "err", err)
		// Continue without persistent storage (fallback)
		accStore = nil
	}

	r := &Replica{
		id:               id,
		addr:             addr,
		peers:            filterOut(peers, addr),
		appliedTaus:      make(map[int64]bool),
		accStore:         accStore,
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
		wal:              make(map[string]*WALEntry),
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

	// Store shard configuration
	r.shardID = cfg.ShardID
	r.numShards = cfg.NumShards
	r.shardStart = cfg.ShardStart
	r.shardEnd = cfg.ShardEnd

	// Initialize accounts in bbolt for this shard
	if r.accStore != nil {
		// Use config values if provided, fallback to legacy shardRange
		start, end := cfg.ShardStart, cfg.ShardEnd
		if start == 0 && end == 0 {
			start, end = shardRange(cfg.ShardID)
		}
		if start > 0 && end > 0 {
			expectedCount := end - start + 1
			currentCount := r.accStore.Count()
			// Re-initialize if store is empty OR if shard size changed (config change)
			if currentCount == 0 || currentCount != expectedCount {
				if currentCount != 0 {
					lg("BOOT", cfg.NodeID, "evt", "shard_config_changed",
						"old_count", currentCount, "new_count", expectedCount)
				}
				const initBal int64 = 10
				if err := r.accStore.InitShard(start, end, initBal); err != nil {
					lg("BOOT", cfg.NodeID, "evt", "init_shard_error", "err", err)
				} else {
					lg("BOOT", cfg.NodeID, "evt", "init_shard_ok", "start", start, "end", end, "count", r.accStore.Count())
				}
			} else {
				lg("BOOT", cfg.NodeID, "evt", "shard_already_init", "count", r.accStore.Count())
			}
		}
	}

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

	// Use atomic Transfer - single bbolt transaction instead of 2 separate Set calls
	success, _ := r.accStore.Transfer(from, to, int64(amt))

	if success {
		// Track modified accounts on ALL replicas (not just leader)
		// so PrintDB works consistently across the cluster.
		if from != "" {
			r.modifiedAccounts[from] = true
		}
		if to != "" {
			r.modifiedAccounts[to] = true
		}
	}

	// Release intra-shard locks after execution.
	// Lock key for intra-shard is "intra:<tau>"
	intraTxID := fmt.Sprintf("intra:%d", tau)
	delete(r.locks2PC, intraTxID)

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
				// Check if this is a 2PC log entry or a regular ClientReq.
				if is2PCEntry(slot.Val) {
					r.apply2PCEntryLocked(slot.Val, s)
				} else if cr, err := unmarshalVal(slot.Val); err == nil {
					r.applyOnceLocked(cr, s)
				}
			}
			slot.Executed = true
		}
		r.commitIdx = s
	}
}

// apply2PCEntryLocked executes a 2PC log entry (prepare/commit/abort).
// This is called on ALL replicas when the log entry is committed.
func (r *Replica) apply2PCEntryLocked(val []byte, s uint64) {
	entry := unmarshal2PCEntry(val)
	if entry == nil {
		lg("2PC", r.id, "evt", "unmarshal_fail", "s", s)
		return
	}

	lg("2PC", r.id, "evt", "apply_entry", "txID", entry.TxID, "phase", entry.Phase,
		"s", s, "prepareSeq", entry.PrepareSeq)

	tx := &TwoPCTx{
		TxID:     entry.TxID,
		Sender:   entry.Sender,
		Receiver: entry.Receiver,
		Amount:   entry.Amount,
		Phase:    entry.Phase,
	}

	switch entry.Phase {
	case TwoPCPhasePrepare:
		// Apply prepare: check locks and balance, then install lock.
		// Pass PrepareSeq to store in lock entry (for later COMMIT to reference same seq).
		if err := r.run2PCPrepareLocked(tx, entry.PrepareSeq); err != nil {
			lg("2PC", r.id, "evt", "prepare_apply_fail", "txID", entry.TxID, "err", err)
		}

	case TwoPCPhaseCommit, TwoPCPhaseAbort:
		// Apply commit/abort: update balances (commit) or just release lock (abort).
		if err := r.run2PCDecideLocked(tx); err != nil {
			lg("2PC", r.id, "evt", "decide_apply_fail", "txID", entry.TxID, "err", err)
		}
	}
}

// run2PCPrepareLocked is the internal prepare logic (called with lock held).
// Per protocol: Check balance, acquire lock, EXECUTE the transaction, write WAL.
// prepareSeq is the sequence number 's' used for this PREPARE (stored for COMMIT to reference).
func (r *Replica) run2PCPrepareLocked(tx *TwoPCTx, prepareSeq uint64) error {
	// Determine which account(s) this replica owns (via bbolt).
	senderBal, hasSender := r.accStore.Get(tx.Sender)
	recvBal, hasReceiver := r.accStore.Get(tx.Receiver)

	if !hasSender && !hasReceiver {
		return fmt.Errorf("this replica owns neither sender nor receiver")
	}

	// Check for conflicting locks on the account(s) we own.
	for _, ent := range r.locks2PC {
		if hasSender {
			if ent.sender == tx.Sender || ent.receiver == tx.Sender {
				return fmt.Errorf("sender record %s is locked by another tx", tx.Sender)
			}
		}
		if hasReceiver {
			if ent.sender == tx.Receiver || ent.receiver == tx.Receiver {
				return fmt.Errorf("receiver record %s is locked by another tx", tx.Receiver)
			}
		}
	}

	// If we own the sender (coordinator role), check balance.
	if hasSender {
		if senderBal < tx.Amount {
			return fmt.Errorf("insufficient funds: have %d, need %d", senderBal, tx.Amount)
		}
	}

	// Write WAL entry BEFORE executing (for rollback on abort).
	r.wal[tx.TxID] = &WALEntry{
		TxID:         tx.TxID,
		Sender:       tx.Sender,
		Receiver:     tx.Receiver,
		Amount:       tx.Amount,
		OldSenderBal: senderBal,
		OldRecvBal:   recvBal,
		HasSender:    hasSender,
		HasReceiver:  hasReceiver,
	}

	// Install lock for the account(s) we own.
	// Store prepareSeq so COMMIT can reference the same sequence number.
	r.locks2PC[tx.TxID] = &lockEntry{
		sender:     tx.Sender,
		receiver:   tx.Receiver,
		amount:     tx.Amount,
		prepareSeq: prepareSeq,
	}

	// EXECUTE the transaction (per protocol: execute during PREPARE).
	if hasSender {
		_ = r.accStore.Set(tx.Sender, senderBal-tx.Amount)
	}
	if hasReceiver {
		_ = r.accStore.Set(tx.Receiver, recvBal+tx.Amount)
	}

	lg("2PC", r.id, "evt", "prepare_applied", "txID", tx.TxID,
		"hasSender", hasSender, "hasReceiver", hasReceiver,
		"senderBal", senderBal, "recvBal", recvBal, "prepareSeq", prepareSeq)
	return nil
}

// run2PCDecideLocked is the internal commit/abort logic (called with lock held).
// Per protocol: Transaction was already executed during PREPARE.
// - COMMIT: Just release lock, clear WAL, mark accounts as modified
// - ABORT: Use WAL to rollback executed changes, then release lock
func (r *Replica) run2PCDecideLocked(tx *TwoPCTx) error {
	ent, ok := r.locks2PC[tx.TxID]
	if !ok {
		// Already applied or unknown tx; treat as no-op.
		// Also clean up WAL if it exists (for idempotency).
		delete(r.wal, tx.TxID)
		return nil
	}

	walEntry, hasWAL := r.wal[tx.TxID]

	switch tx.Phase {
	case TwoPCPhaseCommit:
		// Transaction was already executed during PREPARE.
		// Just mark accounts as modified and clean up.
		if hasWAL {
			if walEntry.HasSender {
				r.modifiedAccounts[walEntry.Sender] = true
			}
			if walEntry.HasReceiver {
				r.modifiedAccounts[walEntry.Receiver] = true
			}
		}
		lg("2PC", r.id, "evt", "commit_applied", "txID", tx.TxID,
			"sender", ent.sender, "receiver", ent.receiver, "amount", ent.amount)

	case TwoPCPhaseAbort:
		// Use WAL to ROLLBACK the executed changes from PREPARE phase.
		if hasWAL {
			if walEntry.HasSender {
				_ = r.accStore.Set(walEntry.Sender, walEntry.OldSenderBal)
				lg("WAL", r.id, "evt", "abort_rollback_sender", "txID", tx.TxID,
					"account", walEntry.Sender, "restoredTo", walEntry.OldSenderBal)
			}
			if walEntry.HasReceiver {
				_ = r.accStore.Set(walEntry.Receiver, walEntry.OldRecvBal)
				lg("WAL", r.id, "evt", "abort_rollback_receiver", "txID", tx.TxID,
					"account", walEntry.Receiver, "restoredTo", walEntry.OldRecvBal)
			}
		}
		lg("2PC", r.id, "evt", "abort_applied", "txID", tx.TxID)
	}

	// Clean up lock and WAL entry
	delete(r.locks2PC, tx.TxID)
	delete(r.wal, tx.TxID)
	return nil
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
		// Per protocol: "you must stop the failed node's timer; otherwise,
		// it will continue running, leading to an increased ballot number"
		r.stopElectionTimerLocked()
		// Clear pending requests so timer won't restart
		r.pendingReqs = make(map[int64]struct{})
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

// shardRange returns (start, end) account ID range for a shard.
// This is a legacy fallback for backward compatibility.
// For dynamic configuration, use Config.ShardStart/ShardEnd directly.
// Default: 3 shards with 3000 accounts each (9000 total)
func shardRange(shardID uint32) (int, int) {
	const (
		defaultNumShards     = 3
		defaultTotalAccounts = 9000
	)
	accountsPerShard := defaultTotalAccounts / defaultNumShards

	if shardID < 1 || shardID > defaultNumShards {
		return 0, 0
	}

	start := int((shardID-1)*uint32(accountsPerShard)) + 1
	end := int(shardID) * accountsPerShard
	if shardID == defaultNumShards {
		end = defaultTotalAccounts
	}
	return start, end
}

// ShardRangeForReplica returns the shard range for this replica
func (r *Replica) ShardRangeForReplica() (int, int) {
	if r.shardStart > 0 && r.shardEnd > 0 {
		return r.shardStart, r.shardEnd
	}
	return shardRange(r.shardID)
}

// -------------- Account Store Helper Methods --------------

// getAccount retrieves account balance from bbolt store.
func (r *Replica) getAccount(accountID string) (int64, bool) {
	if r.accStore == nil {
		return 0, false
	}
	return r.accStore.Get(accountID)
}

// setAccount stores account balance in bbolt store.
func (r *Replica) setAccount(accountID string, balance int64) {
	if r.accStore == nil {
		return
	}
	if err := r.accStore.Set(accountID, balance); err != nil {
		lg("DB", r.id, "evt", "set_account_error", "account", accountID, "err", err)
	}
}

// hasAccount checks if an account exists in the store.
func (r *Replica) hasAccount(accountID string) bool {
	_, exists := r.getAccount(accountID)
	return exists
}

// updateAccount atomically updates an account balance.
func (r *Replica) updateAccount(accountID string, delta int64) {
	if r.accStore == nil {
		return
	}
	if err := r.accStore.Update(accountID, func(current int64) int64 {
		return current + delta
	}); err != nil {
		lg("DB", r.id, "evt", "update_account_error", "account", accountID, "err", err)
	}
}

func (r *Replica) SetShardRange(ctx context.Context, req *api.ShardRange) (*emptypb.Empty, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	start := int(req.GetStart())
	end := int(req.GetEnd())
	const initBal int64 = 10

	// Re-init shard accounts in bbolt
	if r.accStore != nil {
		if err := r.accStore.InitShard(start, end, initBal); err != nil {
			lg("DB", r.id, "evt", "set_shard_range_error", "err", err)
			return nil, err
		}
		lg("DB", r.id, "evt", "set_shard_range_ok", "start", start, "end", end)
	}

	return &emptypb.Empty{}, nil
}

// MoveAccountOut removes an account from this shard and returns its balance.
// Used during resharding to move an account to another shard.
func (r *Replica) MoveAccountOut(ctx context.Context, req *api.MoveAccountOutReq) (*api.MoveAccountOutResp, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	account := req.GetAccount()
	if account == "" {
		return &api.MoveAccountOutResp{Ok: false, Err: "empty account"}, nil
	}

	// Get the current balance
	balance, exists := r.accStore.Get(account)
	if !exists {
		return &api.MoveAccountOutResp{Ok: false, Err: "account not found"}, nil
	}

	// Delete the account from this shard
	if err := r.accStore.Delete(account); err != nil {
		return &api.MoveAccountOutResp{Ok: false, Err: err.Error()}, nil
	}

	// Mark as no longer modified in this shard
	delete(r.modifiedAccounts, account)

	lg("RESHARD", r.id, "evt", "move_account_out", "account", account, "balance", balance)

	return &api.MoveAccountOutResp{Ok: true, Balance: balance}, nil
}

// MoveAccountIn adds an account to this shard with the given balance.
// Used during resharding to receive an account from another shard.
func (r *Replica) MoveAccountIn(ctx context.Context, req *api.MoveAccountInReq) (*api.MoveAccountInResp, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	account := req.GetAccount()
	balance := req.GetBalance()

	if account == "" {
		return &api.MoveAccountInResp{Ok: false, Err: "empty account"}, nil
	}

	// Check if account already exists
	if _, exists := r.accStore.Get(account); exists {
		return &api.MoveAccountInResp{Ok: false, Err: "account already exists"}, nil
	}

	// Create the account with the given balance
	if err := r.accStore.Set(account, balance); err != nil {
		return &api.MoveAccountInResp{Ok: false, Err: err.Error()}, nil
	}

	// Mark as modified
	r.modifiedAccounts[account] = true

	lg("RESHARD", r.id, "evt", "move_account_in", "account", account, "balance", balance)

	return &api.MoveAccountInResp{Ok: true}, nil
}

// ResetNode resets the node to a fresh initial state.
// Clears all state: accounts, WAL, Paxos log, caches, and unsilences the node.
func (r *Replica) ResetNode(ctx context.Context, req *api.ResetNodeReq) (*api.ResetNodeResp, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	shardID := req.GetShardId()
	if shardID == 0 {
		shardID = r.shardID // use configured shard if not specified
	}

	lg("RESET", r.id, "evt", "reset_node_start", "shard", shardID)

	// 1) Determine account range based on shard ID using dynamic configuration
	var start, end int
	if r.shardStart > 0 && r.shardEnd > 0 && shardID == r.shardID {
		// Use replica's configured shard range
		start, end = r.shardStart, r.shardEnd
	} else {
		// Fallback to legacy calculation for backward compatibility
		start, end = shardRange(shardID)
	}

	if start == 0 || end == 0 {
		return &api.ResetNodeResp{Ok: false, Err: fmt.Sprintf("invalid shard_id %d", shardID)}, nil
	}

	// 2) Reset account store with fresh balances
	const initBal int64 = 10
	if r.accStore != nil {
		if err := r.accStore.InitShard(start, end, initBal); err != nil {
			return &api.ResetNodeResp{Ok: false, Err: fmt.Sprintf("reset accounts: %v", err)}, nil
		}
	}

	// 3) Clear WAL
	r.wal = make(map[string]*WALEntry)

	// 4) Clear 2PC locks
	r.locks2PC = make(map[string]*lockEntry)

	// 5) Clear modified accounts tracking
	r.modifiedAccounts = make(map[string]bool)

	// 6) Reset Paxos state
	r.log = make(map[uint64]*Slot)
	r.commitIdx = 0
	r.nextSeq = 1
	r.promised = nil
	r.leaderBallot = nil
	r.leaderAddr = ""

	// 7) Clear reply cache and tau tracking
	r.lastReplyTau = make(map[string]int64)
	r.replyCache = make(map[string]*api.ClientResp)
	r.appliedTaus = make(map[int64]bool)

	// 8) Clear view history
	r.viewHistory = nil

	// 9) Clear pending requests
	r.pendingReqs = make(map[int64]struct{})

	// 10) Reset checkpoint
	r.lastCkptN = 0

	// 11) Unsilence the node
	r.gate.SetSilenced(false)
	r.silenced = false

	// 12) Clear disk store state if exists
	if r.store != nil {
		r.store.ClearState()
	}

	lg("RESET", r.id, "evt", "reset_node_complete", "shard", shardID, "accounts", fmt.Sprintf("%d-%d", start, end))

	return &api.ResetNodeResp{Ok: true}, nil
}

// Run2PCPrepare is called during 2PC prepare phase.
// Per protocol: Check balance, acquire lock, EXECUTE the transaction, write WAL.
// - Coordinator (sender's shard): checks balance, deducts from sender
// - Participant (receiver's shard): adds to receiver
// The function auto-detects role based on which account exists in this replica.
func (r *Replica) Run2PCPrepare(ctx context.Context, tx *TwoPCTx) error {
	if tx.Phase != TwoPCPhasePrepare {
		return fmt.Errorf("Run2PCPrepare: expected PREPARE phase")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Determine which account(s) this replica owns (via bbolt).
	senderBal, hasSender := r.accStore.Get(tx.Sender)
	recvBal, hasReceiver := r.accStore.Get(tx.Receiver)

	if !hasSender && !hasReceiver {
		return fmt.Errorf("this replica owns neither sender nor receiver")
	}

	// 1) Check for conflicting locks on the account(s) we own.
	for _, ent := range r.locks2PC {
		if hasSender {
			if ent.sender == tx.Sender || ent.receiver == tx.Sender {
				return fmt.Errorf("sender record %s is locked by another tx", tx.Sender)
			}
		}
		if hasReceiver {
			if ent.sender == tx.Receiver || ent.receiver == tx.Receiver {
				return fmt.Errorf("receiver record %s is locked by another tx", tx.Receiver)
			}
		}
	}

	// 2) If we own the sender (coordinator role), check balance.
	if hasSender {
		if senderBal < tx.Amount {
			return fmt.Errorf("insufficient funds: have %d, need %d", senderBal, tx.Amount)
		}
	}

	// 3) Write WAL entry BEFORE executing (for rollback on abort).
	//    This records the current balances so we can restore them if needed.
	r.wal[tx.TxID] = &WALEntry{
		TxID:         tx.TxID,
		Sender:       tx.Sender,
		Receiver:     tx.Receiver,
		Amount:       tx.Amount,
		OldSenderBal: senderBal,
		OldRecvBal:   recvBal,
		HasSender:    hasSender,
		HasReceiver:  hasReceiver,
	}
	lg("WAL", r.id, "evt", "write", "txID", tx.TxID, "hasSender", hasSender, "hasReceiver", hasReceiver,
		"oldSenderBal", senderBal, "oldRecvBal", recvBal)

	// 4) Install lock for the account(s) we own.
	// Note: prepareSeq is 0 here since this function is called directly (not via Paxos).
	// The main flow uses Propose2PC which sets prepareSeq properly.
	r.locks2PC[tx.TxID] = &lockEntry{
		sender:     tx.Sender,
		receiver:   tx.Receiver,
		amount:     tx.Amount,
		prepareSeq: 0,
	}

	// 5) EXECUTE the transaction (per protocol: execute during PREPARE).
	//    Balance changes are applied now; WAL enables rollback on ABORT.
	if hasSender {
		newBal := senderBal - tx.Amount
		_ = r.accStore.Set(tx.Sender, newBal)
		lg("2PC", r.id, "evt", "prepare_execute_deduct", "txID", tx.TxID,
			"account", tx.Sender, "oldBal", senderBal, "newBal", newBal)
	}
	if hasReceiver {
		newBal := recvBal + tx.Amount
		_ = r.accStore.Set(tx.Receiver, newBal)
		lg("2PC", r.id, "evt", "prepare_execute_credit", "txID", tx.TxID,
			"account", tx.Receiver, "oldBal", recvBal, "newBal", newBal)
	}

	return nil
}

// Run2PCDecide applies COMMIT/ABORT for a prepared 2PC tx.
// Per protocol: Transaction was already executed during PREPARE.
// - COMMIT: Just release lock, clear WAL, mark accounts as modified
// - ABORT: Use WAL to rollback executed changes, then release lock
func (r *Replica) Run2PCDecide(ctx context.Context, tx *TwoPCTx) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	ent, ok := r.locks2PC[tx.TxID]
	if !ok {
		// Already applied or unknown tx; treat as no-op.
		// Also clean up WAL if it exists (for idempotency).
		delete(r.wal, tx.TxID)
		return nil
	}

	walEntry, hasWAL := r.wal[tx.TxID]

	switch tx.Phase {
	case TwoPCPhaseCommit:
		// Transaction was already executed during PREPARE.
		// Just mark accounts as modified and clean up.
		if hasWAL {
			if walEntry.HasSender {
				r.modifiedAccounts[walEntry.Sender] = true
			}
			if walEntry.HasReceiver {
				r.modifiedAccounts[walEntry.Receiver] = true
			}
		}
		lg("2PC", r.id, "evt", "commit_finalize", "txID", tx.TxID,
			"sender", ent.sender, "receiver", ent.receiver)

	case TwoPCPhaseAbort:
		// Use WAL to ROLLBACK the executed changes from PREPARE phase.
		if hasWAL {
			if walEntry.HasSender {
				oldBal, _ := r.accStore.Get(walEntry.Sender)
				_ = r.accStore.Set(walEntry.Sender, walEntry.OldSenderBal)
				lg("WAL", r.id, "evt", "abort_rollback_sender", "txID", tx.TxID,
					"account", walEntry.Sender, "rolledBackFrom", oldBal, "restoredTo", walEntry.OldSenderBal)
			}
			if walEntry.HasReceiver {
				oldBal, _ := r.accStore.Get(walEntry.Receiver)
				_ = r.accStore.Set(walEntry.Receiver, walEntry.OldRecvBal)
				lg("WAL", r.id, "evt", "abort_rollback_receiver", "txID", tx.TxID,
					"account", walEntry.Receiver, "rolledBackFrom", oldBal, "restoredTo", walEntry.OldRecvBal)
			}
		} else {
			lg("WAL", r.id, "evt", "abort_no_wal", "txID", tx.TxID)
		}

	default:
		return fmt.Errorf("Run2PCDecide: unexpected phase %v", tx.Phase)
	}

	// Clean up lock and WAL entry
	delete(r.locks2PC, tx.TxID)
	delete(r.wal, tx.TxID)
	return nil
}

// Propose2PC runs Paxos consensus for a 2PC operation (prepare/commit/abort).
// This ensures all replicas in the cluster execute the 2PC operation.
// Per protocol: PREPARE and COMMIT use the same sequence number 's', distinguished by P/C marker.
func (r *Replica) Propose2PC(ctx context.Context, tx *TwoPCTx) error {
	lg("2PC", r.id, "evt", "propose_start", "txID", tx.TxID, "phase", tx.Phase)

	var prepareSeq uint64

	// First, run local validation (for prepare phase only).
	// This ensures we don't waste consensus on an operation that will fail.
	if tx.Phase == TwoPCPhasePrepare {
		r.mu.Lock()
		// Determine which account(s) this replica owns (via bbolt).
		senderBal, hasSender := r.accStore.Get(tx.Sender)
		_, hasReceiver := r.accStore.Get(tx.Receiver)

		if !hasSender && !hasReceiver {
			r.mu.Unlock()
			return fmt.Errorf("this replica owns neither sender nor receiver")
		}

		// Check for conflicting locks.
		for _, ent := range r.locks2PC {
			if hasSender {
				if ent.sender == tx.Sender || ent.receiver == tx.Sender {
					r.mu.Unlock()
					return fmt.Errorf("sender record %s is locked by another tx", tx.Sender)
				}
			}
			if hasReceiver {
				if ent.sender == tx.Receiver || ent.receiver == tx.Receiver {
					r.mu.Unlock()
					return fmt.Errorf("receiver record %s is locked by another tx", tx.Receiver)
				}
			}
		}

		// Check balance if we own the sender.
		if hasSender {
			if senderBal < tx.Amount {
				r.mu.Unlock()
				return fmt.Errorf("insufficient funds: have %d, need %d", senderBal, tx.Amount)
			}
		}
		r.mu.Unlock()
	} else {
		// For COMMIT/ABORT: look up the PrepareSeq from the lock entry
		r.mu.Lock()
		if lockEnt, ok := r.locks2PC[tx.TxID]; ok {
			prepareSeq = lockEnt.prepareSeq
		}
		r.mu.Unlock()
	}

	// Run Paxos consensus using the same mechanism as normal proposals.
	// Try fast path first if we're already the leader.
	r.mu.Lock()
	isLeader := r.leaderBallot != nil && r.leaderAddr == r.addr
	b := r.promised
	s := r.nextSeq
	r.mu.Unlock()

	// For PREPARE, we'll use 's' as the PrepareSeq
	if tx.Phase == TwoPCPhasePrepare {
		prepareSeq = s
	}

	// Create the 2PC log entry with PrepareSeq
	entry := &TwoPCLogEntry{
		TxID:       tx.TxID,
		Sender:     tx.Sender,
		Receiver:   tx.Receiver,
		Amount:     tx.Amount,
		Phase:      tx.Phase,
		PrepareSeq: prepareSeq, // Same 's' for both PREPARE and COMMIT
	}
	val := marshal2PCEntry(entry)

	if isLeader && b != nil {
		lg("2PC", r.id, "evt", "fast_path_attempt", "txID", tx.TxID, "s", s, "prepareSeq", prepareSeq)
		if ok := r.acceptRoundWithLeader(ctx, b, s, val); ok {
			r.mu.Lock()
			r.nextSeq++
			r.mu.Unlock()
			if ok2 := r.commitRoundWithLeader(ctx, b, s, val); ok2 {
				lg("2PC", r.id, "evt", "fast_path_success", "txID", tx.TxID, "s", s, "prepareSeq", prepareSeq)
				return nil
			}
		}
		lg("2PC", r.id, "evt", "fast_path_failed", "txID", tx.TxID)
	}

	// Fall back to full Paxos proposal.
	lg("2PC", r.id, "evt", "full_paxos_start", "txID", tx.TxID)

	b, quorum := r.prepareRoundNew(ctx)
	if b == nil {
		return fmt.Errorf("2PC prepare failed: no quorum")
	}

	ok, entries := r.installAndBroadcastNewView(ctx, b, quorum)
	if !ok {
		return fmt.Errorf("2PC new-view failed: no quorum")
	}
	if err := r.recoverView(ctx, b, entries); err != nil {
		return err
	}

	r.mu.Lock()
	s = r.nextSeq
	// For PREPARE via full path, update prepareSeq to the actual slot used
	if tx.Phase == TwoPCPhasePrepare {
		prepareSeq = s
		entry.PrepareSeq = s
		val = marshal2PCEntry(entry)
	}
	r.upsertSlotLocked(s)
	r.nextSeq++
	r.mu.Unlock()

	lg("2PC", r.id, "evt", "accept_start", "txID", tx.TxID, "s", s, "prepareSeq", prepareSeq)
	if ok := r.acceptRoundWithLeader(ctx, b, s, val); !ok {
		return fmt.Errorf("2PC accept failed: no quorum")
	}

	lg("2PC", r.id, "evt", "commit_start", "txID", tx.TxID, "s", s, "prepareSeq", prepareSeq)
	r.commitRoundWithLeader(ctx, b, s, val)

	r.mu.Lock()
	r.leaderBallot = b
	r.leaderAddr = r.addr
	r.mu.Unlock()

	lg("2PC", r.id, "evt", "propose_success", "txID", tx.TxID, "phase", tx.Phase, "prepareSeq", prepareSeq)
	return nil
}
