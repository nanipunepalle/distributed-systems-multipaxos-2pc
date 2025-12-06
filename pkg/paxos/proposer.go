// pkg/replica/proposer.go
package paxos

import (
	"context"
	"fmt"
	"sort"
	"time"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

func (r *Replica) Propose(ctx context.Context, cr *api.ClientReq) error {
	lg("PROP", r.id, "step", "prepare_start", "tau", cr.GetTau())

	b, quorum := r.prepareRoundNew(ctx)
	if b == nil {
		lg("PROP", r.id, "step", "prepare_no_quorum", "tau", cr.GetTau())
		return fmt.Errorf("prepare failed: no quorum")
	}

	ok, entries := r.installAndBroadcastNewView(ctx, b, quorum)
	if !ok {
		return fmt.Errorf("new-view failed: no quorum")
	}
	if err := r.recoverView(ctx, b, entries); err != nil {
		return err
	}

	// === INTRA-SHARD LOCKING ===
	// Now that we've become leader, check and acquire locks before accepting.
	from := cr.GetTx().GetSender()
	to := cr.GetTx().GetReceiver()
	tau := cr.GetTau()
	intraTxID := fmt.Sprintf("intra:%d", tau)

	r.mu.Lock()
	// Check if sender or receiver is locked by another transaction
	for lockID, ent := range r.locks2PC {
		if lockID == intraTxID {
			continue // our own lock from a retry
		}
		if ent.sender == from || ent.receiver == from ||
			ent.sender == to || ent.receiver == to {
			r.mu.Unlock()
			lg("PROP", r.id, "evt", "skip_locked", "tau", tau, "from", from, "to", to, "blocking_tx", lockID)
			return fmt.Errorf("record locked by another transaction")
		}
	}

	// Acquire locks on both sender and receiver
	r.locks2PC[intraTxID] = &lockEntry{
		sender:   from,
		receiver: to,
		amount:   int64(cr.GetTx().GetAmount()),
	}
	lg("PROP", r.id, "evt", "lock_acquired", "tau", tau, "from", from, "to", to)

	s := r.nextSeq
	r.upsertSlotLocked(s)
	r.nextSeq++
	r.mu.Unlock()

	val := r.marshalClient(cr)
	lg("PROP", r.id, "step", "accept_start", "b", fmtBallot(b), "s", s)
	if ok := r.acceptRoundWithLeader(ctx, b, s, val); !ok {
		// Release lock on failure
		r.mu.Lock()
		delete(r.locks2PC, intraTxID)
		r.mu.Unlock()
		lg("PROP", r.id, "step", "accept_no_quorum", "b", fmtBallot(b), "s", s)
		return fmt.Errorf("accept failed: no quorum")
	}

	lg("PROP", r.id, "step", "commit_broadcast", "b", fmtBallot(b), "s", s)
	r.commitRoundWithLeader(ctx, b, s, val)
	// Note: lock is released in applyOnceLocked after execution

	r.mu.Lock()
	r.leaderBallot = b
	r.leaderAddr = r.addr
	r.mu.Unlock()
	lg("PROP", r.id, "evt", "leadership_set", "b", fmtBallot(b), "addr", r.addr)
	return nil
}

func (r *Replica) recoverView(ctx context.Context, b *api.Ballot, entries []*api.LogEntry) error {
	for _, e := range entries {
		s := e.GetS()
		val := e.GetVal()

		if ok := r.acceptRoundWithLeader(ctx, b, s, val); !ok {
			return fmt.Errorf("recover accept failed: s=%d", s)
		}
		if ok2 := r.commitRoundWithLeader(ctx, b, s, val); !ok2 {
			return fmt.Errorf("recover commit failed: s=%d", s)
		}
	}
	return nil
}

func (r *Replica) marshalClient(cr *api.ClientReq) []byte {
	b, _ := marshalVal(cr)
	return b
}

func (r *Replica) prepareRoundNew(ctx context.Context) (*api.Ballot, []*api.PromiseResp) {
	r.mu.Lock()
	b := r.selfBallotBumpLocked()
	r.mu.Unlock()

	lg("PREPARE", r.id, "evt", "broadcast", "b", fmtBallot(b), "peers", len(r.peers))

	total := r.totalReplicas()
	need := quorumSize(total)

	type res struct{ pr *api.PromiseResp }
	ch := make(chan res, len(r.peers))

	for _, addr := range r.peers {
		go func(a string) {
			cl, ok := r.ensurePeerClient(a)
			if !ok {
				ch <- res{}
				lg("PREPARE", r.id, "evt", "peer_client_ensure")
				return
			}
			ctx2, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			defer cancel()
			start := time.Now()
			pr, err := cl.Prepare(ctx2, &api.PromiseReq{B: b, LeaderAddr: r.addr})
			lat := time.Since(start).Milliseconds()
			if err != nil || pr == nil || !pr.GetOk() {
				lg("PREPARE", r.id, "evt", "peer_no", "peer", a, "lat_ms", lat, "err", err)
				ch <- res{}
				return
			}
			lg("PREPARE", r.id, "evt", "peer_yes", "peer", a, "lat_ms", lat, "entries", len(pr.GetAcceptLog()))
			ch <- res{pr: pr}
		}(addr)
	}

	self := &api.PromiseResp{
		Ok:        true,
		B:         b,
		AcceptLog: r.snapshotAcceptLog(),
	}

	acks := 1
	quorum := []*api.PromiseResp{self}
	for i := 0; i < len(r.peers); i++ {
		rs := <-ch
		if rs.pr != nil && rs.pr.GetOk() {
			quorum = append(quorum, rs.pr)
			acks++
		}
	}

	if acks < need {
		lg("PREPARE", r.id, "evt", "no_quorum", "acks", acks, "need", need)
		return nil, nil
	}
	lg("PREPARE", r.id, "evt", "quorum_ok", "acks", acks)
	return b, quorum
}

func (r *Replica) snapshotAcceptLog() []*api.LogEntry {
	entries := make([]*api.LogEntry, 0, len(r.log))
	for s, slot := range r.log {
		if slot == nil {
			continue
		}
		if !(slot.Accepted || slot.Committed) {
			continue
		}
		entries = append(entries, &api.LogEntry{
			B:   slot.B,
			S:   s,
			Val: append([]byte(nil), slot.Val...),
		})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].S < entries[j].S })
	return entries
}

type mergedEntry struct {
	b   *api.Ballot
	val []byte
}

func mergeAcceptLogs(quorum []*api.PromiseResp) (map[uint64]mergedEntry, uint64) {
	out := make(map[uint64]mergedEntry)
	var maxS uint64 = 0
	for _, pr := range quorum {
		for _, e := range pr.GetAcceptLog() {
			if e.GetS() > maxS {
				maxS = e.GetS()
			}
			me, ok := out[e.GetS()]
			if !ok || ballotLess(me.b, e.GetB()) {
				out[e.GetS()] = mergedEntry{
					b:   &api.Ballot{N: e.GetB().GetN(), Id: e.GetB().GetId()},
					val: append([]byte(nil), e.GetVal()...),
				}
			}
		}
	}
	return out, maxS
}

func (r *Replica) installAndBroadcastNewView(ctx context.Context, b *api.Ballot, quorum []*api.PromiseResp) (bool, []*api.LogEntry) {
	merged, maxS := mergeAcceptLogs(quorum)

	entries := make([]*api.LogEntry, 0, maxS)
	for s := uint64(1); s <= maxS; s++ {
		if me, ok := merged[s]; ok && len(me.val) > 0 {
			entries = append(entries, &api.LogEntry{B: b, S: s, Val: me.val})
		} else {
			entries = append(entries, &api.LogEntry{B: b, S: s, Val: nil})
		}
	}

	r.mu.Lock()
	for _, e := range entries {
		if e.S <= r.commitIdx {
			continue
		}
		sl := r.upsertSlotLocked(e.S)
		if sl.Executed || sl.Committed {
			continue
		}
		if sl.B == nil || ballotLess(sl.B, b) {
			sl.B = b
			sl.Val = clone(e.Val)
		}
	}
	if next := maxS + 1; next > r.nextSeq {
		r.nextSeq = next
	}
	r.mu.Unlock()

	ok := r.broadcastNewView(ctx, &api.NewViewReq{
		B:          b,
		LeaderAddr: r.addr,
		Entries:    entries,
	})
	return ok, entries
}

func (r *Replica) acceptRoundWithLeader(ctx context.Context, b *api.Ballot, s uint64, val []byte) bool {
	total := r.totalReplicas()
	need := quorumSize(total)
	lg("ACCEPT", r.id, "evt", "broadcast_with_leader", "b", fmtBallot(b), "s", s, "need", need, "total", total)

	type res struct{ ok bool }
	ch := make(chan res, len(r.peers))

	for _, addr := range r.peers {
		go func(a string) {
			cl, ok := r.ensurePeerClient(a)
			if !ok {
				ch <- res{}
				return
			}
			ctx2, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			defer cancel()
			start := time.Now()
			ar, err := cl.Accept(ctx2, &api.AcceptReq{
				B: b, S: s, Val: val, LeaderAddr: r.addr,
			})
			lat := time.Since(start).Milliseconds()
			if err != nil || ar == nil || !ar.GetOk() {
				lg("ACCEPT", r.id, "evt", "peer_no", "peer", a, "lat_ms", lat, "err", err)
				ch <- res{}
				return
			}
			lg("ACCEPT", r.id, "evt", "peer_yes", "peer", a, "lat_ms", lat)
			ch <- res{ok: true}
		}(addr)
	}

	r.mu.Lock()
	if ballotLess(b, r.promised) {
		r.mu.Unlock()
		lg("ACCEPT", r.id, "evt", "self_no", "promised", fmtBallot(r.promised))
		for i := 0; i < len(r.peers); i++ {
			<-ch
		}
		return false
	}

	sl := r.upsertSlotLocked(s)
	if !sl.Committed && !sl.Executed {
		if sl.B == nil || ballotLess(sl.B, b) {
			sl.B = b
			sl.Val = clone(val)
		}
	}
	sl.Accepted = true
	_ = r.store.SaveState(nil, r.log)

	r.mu.Unlock()
	lg("ACCEPT", r.id, "evt", "self_yes", "s", s)

	acks := 1
	for i := 0; i < len(r.peers); i++ {
		if rs := <-ch; rs.ok {
			acks++
		}
	}
	ok := acks >= need
	lg("ACCEPT", r.id, "evt", "tally_with_leader", "acks", acks, "need", need, "ok", ok)
	return ok
}

func (r *Replica) commitRoundWithLeader(ctx context.Context, b *api.Ballot, s uint64, val []byte) bool {
	r.mu.Lock()
	sl := r.upsertSlotLocked(s)
	if !sl.Executed && !sl.Committed {
		if sl.B == nil || ballotLess(sl.B, b) {
			sl.B = b
			sl.Val = clone(val)
		}
	}
	sl.Committed = true
	_ = r.store.SaveState(nil, r.log)
	r.advanceApplyLocked()
	r.mu.Unlock()

	total := r.totalReplicas()
	need := quorumSize(total)

	type res struct{ ok bool }
	ch := make(chan res, len(r.peers))

	for _, addr := range r.peers {
		go func(a string) {
			cl, ok := r.ensurePeerClient(a)
			if !ok {
				ch <- res{}
				return
			}
			ctx2, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			lg("COMMIT", r.id, "evt", "send_COMMIT", "peer", a, "s", s)
			if _, err := cl.Commit(ctx2, &api.CommitReq{B: b, S: s, Val: val, LeaderAddr: r.addr}); err != nil {
				lg("COMMIT", r.id, "evt", "send_err", "peer", a, "s", s, "err", err)
				ch <- res{}
				return
			}
			ch <- res{ok: true}
		}(addr)
	}

	acks := 1
	for i := 0; i < len(r.peers); i++ {
		select {
		case rs := <-ch:
			if rs.ok {
				acks++
			}
		case <-ctx.Done():
			lg("COMMIT", r.id, "evt", "ctx_done", "s", s, "err", ctx.Err())
			return acks >= need
		}
	}
	lg("COMMIT", r.id, "evt", "tally_sync", "acks", acks, "need", need, "s", s)
	return acks >= need
}

func (r *Replica) broadcastNewView(ctx context.Context, nv *api.NewViewReq) bool {
	total := r.totalReplicas()
	need := quorumSize(total)
	lg("NEWVIEW", r.id, "evt", "broadcast", "entries", len(nv.Entries), "need", need)

	type res struct{ ok bool }
	ch := make(chan res, len(r.peers))

	r.mu.Lock()
	r.viewHistory = append(r.viewHistory, ViewRecord{
		When:       time.Now(),
		B:          nv.B,
		LeaderAddr: r.addr,
		Entries:    nv.Entries,
	})
	r.mu.Unlock()

	for _, addr := range r.peers {
		go func(a string) {
			cl, ok := r.ensurePeerClient(a)
			if !ok {
				ch <- res{}
				return
			}
			ctx2, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()

			nr, err := cl.NewView(ctx2, nv)
			if err != nil || nr == nil || !nr.Ok {
				lg("NEWVIEW", r.id, "evt", "peer_no", "peer", a, "err", err)
				ch <- res{}
				return
			}
			lg("NEWVIEW", r.id, "evt", "peer_yes", "peer", a)
			ch <- res{ok: true}
		}(addr)
	}

	acks := 1
	for i := 0; i < len(r.peers); i++ {
		if rs := <-ch; rs.ok {
			acks++
		}
	}
	lg("NEWVIEW", r.id, "evt", "tally", "acks", acks, "need", need)

	return acks >= need
}

func (r *Replica) installCheckpointLocal(msg *api.CheckpointMsg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if msg.GetN() <= r.lastCkptN {
		return
	}
	if msg.GetN() < r.commitIdx {
		return
	}

	r.accounts = make(map[string]int64, len(msg.State))
	for k, v := range msg.State {
		r.accounts[k] = v
	}

	for s := range r.log {
		if s <= msg.N {
			delete(r.log, s)
		}
	}
	r.lastCkptN = msg.N
	r.commitIdx = msg.N
	if r.nextSeq <= msg.N {
		r.nextSeq = msg.N + 1
	}

	r.appliedTaus = make(map[int64]bool)
	r.replyCache = make(map[string]*api.ClientResp)
	r.lastReplyTau = make(map[string]int64)

	_ = r.store.SaveState(r.promised, r.log)
}

func (r *Replica) broadcastCheckpoint(ctx context.Context, n uint64, state map[string]int64) {
	msg := &api.CheckpointMsg{N: n, State: state}

	r.installCheckpointLocal(msg)

	type res struct{ ok bool }
	ch := make(chan res, len(r.peers))
	for _, a := range r.peers {
		go func(addr string) {
			cl, ok := r.ensurePeerClient(addr)
			if !ok {
				ch <- res{}
				return
			}
			ctx2, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			if resp, err := cl.Checkpoint(ctx2, msg); err == nil && resp.GetOk() {
				ch <- res{ok: true}
			} else {
				ch <- res{}
			}
		}(a)
	}
	for i := 0; i < len(r.peers); i++ {
		<-ch
	}
}
