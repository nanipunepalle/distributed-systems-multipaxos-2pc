// pkg/paxos/inspect.go
package paxos

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (r *Replica) PrintLog(ctx context.Context, _ *emptypb.Empty) (*api.LogDump, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entries := make([]*api.LogEntryMeta, 0, len(r.log))
	for s, slot := range r.log {
		if slot == nil {
			continue
		}
		st := "X"
		switch {
		case slot.Executed:
			st = "E"
		case slot.Committed:
			st = "C"
		case slot.Accepted:
			st = "A"
		}
		entries = append(entries, &api.LogEntryMeta{
			B:      slot.B,
			Seq:    s,
			Status: st,
			Val:    compactVal(slot.Val),
		})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Seq < entries[j].Seq })
	return &api.LogDump{Entries: entries}, nil
}

// func (r *Replica) PrintDB(ctx context.Context, _ *emptypb.Empty) (*api.DBDump, error) {
// 	r.mu.Lock()
// 	defer r.mu.Unlock()

// 	pairs := make([]*api.DBPair, 0, len(r.accounts))
// 	for k, v := range r.accounts {
// 		pairs = append(pairs, &api.DBPair{Account: k, Balance: v})
// 	}
// 	sort.Slice(pairs, func(i, j int) bool { return pairs[i].Account < pairs[j].Account })
// 	return &api.DBDump{Pairs: pairs}, nil
// }

func (r *Replica) PrintDB(ctx context.Context, _ *emptypb.Empty) (*api.DBDump, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	pairs := make([]*api.DBPair, 0, len(r.modifiedAccounts))
	for acc := range r.modifiedAccounts {
		bal := r.accounts[acc]
		pairs = append(pairs, &api.DBPair{
			Account: acc,
			Balance: bal,
		})
	}

	// nice deterministic ordering: sort numerically by account id
	sort.Slice(pairs, func(i, j int) bool {
		ai, _ := strconv.Atoi(pairs[i].Account)
		aj, _ := strconv.Atoi(pairs[j].Account)
		return ai < aj
	})

	return &api.DBDump{Pairs: pairs}, nil
}

// GetBalance returns the balance for a specific account from the accounts map.
// This is used for read-only balance queries and returns the actual balance,
// not just modified accounts.
func (r *Replica) GetBalance(account string) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	bal, exists := r.accounts[account]
	return bal, exists
}

func (r *Replica) PrintStatus(ctx context.Context, q *api.SeqQuery) (*api.StatusDump, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := q.GetSeq()
	slot, ok := r.log[s]
	status := "X"
	if ok && slot != nil {
		switch {
		case slot.Executed:
			status = "E"
		case slot.Committed:
			status = "C"
		case slot.Accepted:
			status = "A"
		}
	}
	return &api.StatusDump{
		Entries: []*api.StatusEntry{{NodeId: r.id, Seq: s, Status: status}},
	}, nil
}

func (r *Replica) PrintView(ctx context.Context, _ *emptypb.Empty) (*api.ViewDump, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]*api.NewViewReq, 0, len(r.viewHistory))
	for _, v := range r.viewHistory {
		req := &api.NewViewReq{
			B:          v.B,
			LeaderAddr: v.LeaderAddr,
			Entries:    v.Entries,
		}
		out = append(out, req)
	}
	return &api.ViewDump{Views: out}, nil
}

func compactVal(b []byte) string {
	if len(b) == 0 {
		return "(noop)"
	}
	var cr api.ClientReq
	if err := proto.Unmarshal(b, &cr); err == nil {
		tx := cr.GetTx()
		return fmt.Sprintf("cid=%s tau=%d %s→%s:%d",
			cr.GetClientId(), cr.GetTau(),
			tx.GetSender(), tx.GetReceiver(), tx.GetAmount())
	}
	return fmt.Sprintf("%dB", len(b))
}
