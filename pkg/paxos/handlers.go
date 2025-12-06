// pkg/paxos/handlers.go
package paxos

import (
	"context"
	"fmt"
	"sort"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

// --------- Phase 1: Prepare/Promise ---------

func (r *Replica) Prepare(ctx context.Context, req *api.PromiseReq) (*api.PromiseResp, error) {
	b := req.GetB()
	start := time.Now()
	lg("PREPARE", r.id, "evt", "recv", "b", fmtBallot(b))

	r.mu.Lock()
	defer r.mu.Unlock()

	if !ballotLess(r.promised, b) && !(r.promised.GetN() == 0 && b.GetN() > 0) {
		lg("PREPARE", r.id, "evt", "reject_lower_or_equal",
			"b", fmtBallot(b), "promised", fmtBallot(r.promised))
		return &api.PromiseResp{Ok: false, B: r.promised, Err: "lower-or-equal ballot"}, nil
	}

	r.promised = b
	if la := req.GetLeaderAddr(); la != "" {
		r.leaderAddr = la
		r.leaderBallot = b
	}

	if err := r.store.SaveState(r.promised, nil); err != nil {
		lg("PREPARE", r.id, "evt", "persist_fail", "err", err)
		return &api.PromiseResp{Ok: false, Err: "persist failed"}, nil
	}

	entries := make([]*api.LogEntry, 0, len(r.log))
	for s, slot := range r.log {
		if slot == nil {
			continue
		}
		entries = append(entries, &api.LogEntry{
			B:   slot.B,
			S:   s,
			Val: append([]byte(nil), slot.Val...),
		})
	}

	println("LENGTH_ENTRIES", len(entries))
	sort.Slice(entries, func(i, j int) bool { return entries[i].S < entries[j].S })

	resp := &api.PromiseResp{
		Ok:        true,
		B:         r.promised,
		AcceptLog: entries,
	}
	lg("PREPARE", r.id, "evt", "promise_empty",
		"lat_ms", time.Since(start).Milliseconds())

	return resp, nil
}

// --------- Phase 2: Accept/Accepted ---------

func (r *Replica) Accept(ctx context.Context, req *api.AcceptReq) (*api.AcceptedResp, error) {
	b := req.GetB()
	s := req.GetS()
	r.mu.Lock()
	r.nextSeq = s + 1
	r.mu.Unlock()
	val := req.GetVal()
	lg("ACCEPT", r.id, "evt", "recv", "b", fmtBallot(b), "s", s, "valBytes", len(val))

	r.mu.Lock()
	defer r.mu.Unlock()

	if ballotLess(b, r.promised) {
		lg("ACCEPT", r.id, "evt", "reject_lower", "b", fmtBallot(b), "promised", fmtBallot(r.promised))
		return &api.AcceptedResp{Ok: false, B: r.promised, Err: "lower ballot than promised"}, nil
	}

	if la := req.GetLeaderAddr(); la != "" {
		r.leaderAddr = la
		r.leaderBallot = b
	}
	sl := r.upsertSlotLocked(s)
	if !sl.Committed && !sl.Executed {
		if sl.B == nil || ballotLess(sl.B, b) {
			sl.B = b
			sl.Val = clone(val)
		}
	}
	sl.Accepted = true
	if err := r.store.SaveState(r.promised, r.log); err != nil {
		lg("ACCEPT", r.id, "evt", "persist_fail", "err", err)
		return &api.AcceptedResp{Ok: false, Err: "persist failed"}, nil
	}

	lg("ACCEPT", r.id, "evt", "accepted", "b", fmtBallot(b), "s", s)
	return &api.AcceptedResp{Ok: true, B: r.promised}, nil
}

// --------- Learn/Commit ---------

func (r *Replica) Commit(ctx context.Context, req *api.CommitReq) (*emptypb.Empty, error) {
	b := req.GetB()
	s := req.GetS()
	r.mu.Lock()
	r.nextSeq = s + 1
	r.mu.Unlock()
	lg("COMMIT", r.id, "evt", "recv", "b", fmtBallot(b), "s", s)

	// Try to unmarshal as ClientReq for logging purposes only.
	// Don't return early on error - the value might be a 2PC entry with "2PC:" prefix.
	cr, _ := unmarshalVal(req.GetVal())

	if la := req.GetLeaderAddr(); la != "" {
		r.leaderAddr = la
		r.leaderBallot = b
	}

	r.mu.Lock()
	sl := r.upsertSlotLocked(s)
	if !sl.Executed && !sl.Committed {
		if sl.B == nil || ballotLess(sl.B, b) {
			sl.B = b
			sl.Val = clone(req.GetVal())
		}
	}
	sl.Committed = true

	if err := r.store.SaveState(nil, r.log); err != nil {
		lg("COMMIT", r.id, "evt", "persist_fail", "err", err)
	}
	r.advanceApplyLocked()
	r.mu.Unlock()

	// Log based on entry type
	if cr != nil {
		lg("COMMIT", r.id, "evt", "applied",
			"tau", cr.GetTau(),
			"from", cr.GetTx().GetSender(),
			"to", cr.GetTx().GetReceiver(),
			"amt", cr.GetTx().GetAmount(),
			"s", s)
	} else if is2PCEntry(req.GetVal()) {
		lg("COMMIT", r.id, "evt", "applied_2pc", "s", s)
	} else {
		lg("COMMIT", r.id, "evt", "applied_noop", "s", s)
	}
	return &emptypb.Empty{}, nil
}

// --------- ClientRequest ---------

func (r *Replica) ClientRequest(ctx context.Context, cr *api.ClientReq) (*api.ClientResp, error) {
	lg("CLIENT", r.id, "evt", "recv",
		"cid", cr.GetClientId(),
		"tau", cr.GetTau(),
		"from", cr.GetTx().GetSender(),
		"to", cr.GetTx().GetReceiver(),
		"amt", cr.GetTx().GetAmount())

	from := cr.GetTx().GetSender()
	to := cr.GetTx().GetReceiver()

	r.mu.Lock()
	if _, seen := r.pendingReqs[cr.GetTau()]; !seen {
		r.pendingReqs[cr.GetTau()] = struct{}{}
	}
	if !r.timerRunning {
		r.startElectionTimerLocked()
	}
	r.mu.Unlock()

	cid := cr.GetClientId()
	tau := cr.GetTau()

	r.mu.Lock()
	last := r.lastReplyTau[cid]

	if tau < last {
		leaderAddr := r.leaderAddr
		r.mu.Unlock()
		return r.errResp(cid, tau, "stale-tau (older than last reply)", leaderAddr), nil
	}

	if tau == last {
		if rep, ok := r.replyCache[cid]; ok && rep.GetTau() == tau {
			resp := cloneResp(rep)
			r.mu.Unlock()
			return resp, nil
		}
	}

	for s, slot := range r.log {
		if slot == nil || len(slot.Val) == 0 {
			continue
		}
		if cr2, err := unmarshalVal(slot.Val); err == nil && cr2.GetTau() == tau {
			if slot.Accepted && !slot.Committed {
				r.mu.Unlock()
				lg("CLIENT", r.id, "evt", "Transaction processing (pending)", "tau=", tau, "S=", s)
				return r.errResp(cid, tau, r.leaderAddr, "Transaction processing (pending)"), nil
			}
			if slot.Committed && !slot.Executed {
				r.mu.Unlock()
				lg("CLIENT", r.id, "evt", "Transaction committed (executing)", "tau=", tau, "S=", s)
				return r.errResp(cid, tau, r.leaderAddr, "Transaction committed (executing)"), nil
			}
		}
	}

	leaderAddr := r.leaderAddr
	isLeader := r.leaderBallot != nil && r.leaderAddr == r.addr
	r.mu.Unlock()

	lg("CURRENT_LEADER", r.id, "leaderAddress", leaderAddr)

	if !isLeader && leaderAddr != "" && leaderAddr != r.addr {
		lg("CLIENT", r.id, "evt", "forward_attempt", "to", leaderAddr, "tau", cr.GetTau())
		if cl, ok := r.ensurePeerClient(leaderAddr); ok {
			ctx2, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			if resp, err := cl.ClientRequest(ctx2, cr); err == nil && resp != nil {
				lg("CLIENT", r.id, "evt", "forward_resp", "ok", resp.GetOk(), "leader", leaderAddr)
				return resp, nil
			}
			lg("CLIENT", r.id, "evt", "forward_fail", "leader", leaderAddr)
		} else {
			lg("CLIENT", r.id, "evt", "forward_missing_client", "leader", leaderAddr)
		}
	}

	if isLeader {
		lg("PROP", r.id, "evt", "fast_accept_start", "tau", cr.GetTau())

		// === INTRA-SHARD LOCKING ===
		// Per protocol: "For each intra-shard transaction (s, r, amt), the leader
		// needs to ensure that there are no locks on data items s and r.
		// If data item s or r is already locked, the leader simply skips the transaction."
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
				lg("CLIENT", r.id, "evt", "skip_locked", "tau", tau, "from", from, "to", to, "blocking_tx", lockID)
				return r.errResp(cid, tau, "record locked by another transaction", r.leaderAddr), nil
			}
		}

		// Acquire locks on both sender and receiver
		r.locks2PC[intraTxID] = &lockEntry{
			sender:   from,
			receiver: to,
			amount:   int64(cr.GetTx().GetAmount()),
		}
		lg("CLIENT", r.id, "evt", "lock_acquired", "tau", tau, "from", from, "to", to)

		b := r.promised
		s := r.nextSeq
		r.mu.Unlock()

		val := r.marshalClient(cr)
		if ok := r.acceptRoundWithLeader(ctx, b, s, val); ok {
			r.mu.Lock()
			r.nextSeq++
			r.mu.Unlock()
			ok2 := r.commitRoundWithLeader(ctx, b, s, val)
			if ok2 {
				lg("CLIENT", r.id, "evt", "reply_ok_fast", "tau", cr.GetTau())
				r.mu.Lock()
				if rep, ok := r.replyCache[cr.GetClientId()]; ok && rep.GetTau() == cr.GetTau() {
					out := cloneResp(rep)
					r.mu.Unlock()
					return out, nil
				}
				r.mu.Unlock()
				return r.errResp(cr.ClientId, cr.Tau, r.leaderAddr, "result pending"), nil
			}
		}

		// Fast path failed, release lock before falling through to Propose
		r.mu.Lock()
		delete(r.locks2PC, intraTxID)
		r.mu.Unlock()
		lg("PROP", r.id, "evt", "fast_accept_failed_fallback", "tau", cr.GetTau())
	}

	lg("PROP", r.id, "evt", "propose_start", "tau", cr.GetTau())
	if err := r.Propose(ctx, cr); err != nil {
		r.mu.Lock()
		la := r.leaderAddr
		r.mu.Unlock()
		lg("PROP", r.id, "evt", "propose_fail", "tau", cr.GetTau(), "err", err, "hint", la)
		return r.errResp(cr.ClientId, cr.Tau, err.Error(), la), nil
	}
	lg("CLIENT", r.id, "evt", "reply_ok", "tau", cr.GetTau())
	return r.okResp(cr.ClientId, cr.Tau, r.leaderAddr, "Transaction Executed Successfully"), nil
}

func (r *Replica) NewView(ctx context.Context, req *api.NewViewReq) (*api.NewViewResp, error) {
	b := req.GetB()

	r.mu.Lock()
	defer r.mu.Unlock()

	if ballotLess(b, r.promised) {
		return &api.NewViewResp{Ok: false, Err: "lower ballot"}, nil
	}

	var maxS uint64 = r.commitIdx
	for _, e := range req.Entries {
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
		sl.Accepted = true
		if e.S > maxS {
			maxS = e.S
		}
	}

	if maxS+1 > r.nextSeq {
		r.nextSeq = maxS + 1
	}

	r.viewHistory = append(r.viewHistory, ViewRecord{
		When:       time.Now(),
		B:          b,
		LeaderAddr: r.leaderAddr,
		Entries:    req.GetEntries(),
	})

	return &api.NewViewResp{Ok: true}, nil
}

func (r *Replica) FetchLeader(ctx context.Context, _ *emptypb.Empty) (*api.FetchLeaderResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &api.FetchLeaderResult{
		LeaderAddr: r.leaderAddr,
	}, nil
}

func (r *Replica) Checkpoint(ctx context.Context, m *api.CheckpointMsg) (*api.CheckpointResp, error) {
	r.installCheckpointLocal(m)
	return &api.CheckpointResp{Ok: true}, nil
}

func (r *Replica) FetchCheckpoint(ctx context.Context, _ *emptypb.Empty) (*api.CheckpointMsg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := make(map[string]int64, len(r.accounts))
	for k, v := range r.accounts {
		st[k] = v
	}
	return &api.CheckpointMsg{N: r.lastCkptN, State: st}, nil
}
