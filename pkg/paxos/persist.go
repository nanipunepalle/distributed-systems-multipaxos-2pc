package paxos

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"

	api "github.com/nanipunepalle/2pc-nanipunepalle/api"
)

// diskStore persists replica state to a single JSON file.
type diskStore struct {
	path string
	mu   sync.Mutex
}

func newDiskStore(dir string) *diskStore {
	if dir == "" {
		dir = "."
	}
	_ = os.MkdirAll(dir, 0o755)
	return &diskStore{path: filepath.Join(dir, "state.json")}
}

type durableState struct {
	Promised  api.Ballot                 `json:"promised"`
	AcceptLog map[uint64]persistLogEntry `json:"accept_log,omitempty"`
}

type persistLogEntry struct {
	B         api.Ballot `json:"b"`
	ValBase64 string     `json:"val_b64,omitempty"`
	Committed bool       `json:"committed,omitempty"`
}

func encodeB64(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(b)
}

func (d *diskStore) LoadState() (*api.Ballot, map[uint64]*Slot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	var s durableState
	if b, err := os.ReadFile(d.path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			p := &api.Ballot{}
			return p, map[uint64]*Slot{}, nil
		}
		return nil, nil, err
	} else {
		if err := json.Unmarshal(b, &s); err != nil {
			return nil, nil, err
		}
	}

	out := make(map[uint64]*Slot, len(s.AcceptLog))
	for seq, pe := range s.AcceptLog {
		v, _ := decodeB64(pe.ValBase64)
		b := pe.B
		out[seq] = &Slot{
			B:         &b,
			Val:       append([]byte(nil), v...),
			Committed: pe.Committed,
		}
	}
	prom := s.Promised
	return &prom, out, nil
}

// SaveState atomically persists (promised, logmap). Passing nil leaves a section unchanged.
// DISABLED: Disk persistence is disabled for performance. State is kept in memory only.
func (d *diskStore) SaveState(promised *api.Ballot, logmap map[uint64]*Slot) error {
	// No-op: Skip disk I/O for better performance.
	// For crash recovery, re-enable the code below.
	return nil

	/*
		d.mu.Lock()
		defer d.mu.Unlock()

		var s durableState
		if b, err := os.ReadFile(d.path); err == nil {
			_ = json.Unmarshal(b, &s)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}

		if promised != nil {
			s.Promised = *promised
		}
		if logmap != nil {
			s.AcceptLog = make(map[uint64]persistLogEntry, len(logmap))
			for seq, slot := range logmap {
				if slot == nil {
					continue
				}
				var b api.Ballot
				if slot.B != nil {
					b = *slot.B
				}
				s.AcceptLog[seq] = persistLogEntry{
					B:         b,
					ValBase64: encodeB64(slot.Val),
					Committed: slot.Committed,
				}
			}
		}

		tmp := d.path + ".tmp"
		j := mustJSON(&s)

		log.Printf("[FS] save start path=%s tmp=%s slots=%d bytes=%d",
			d.path, tmp, len(s.AcceptLog), len(j))

		if err := os.WriteFile(tmp, j, 0o644); err != nil {
			log.Printf("[FS] write err tmp=%s err=%v", tmp, err)
			return err
		}
		if err := os.Rename(tmp, d.path); err != nil {
			log.Printf("[FS] rename err tmp=%s dst=%s err=%v", tmp, d.path, err)
			return err
		}
		log.Printf("[FS] save ok path=%s", d.path)
		return nil
	*/
}

// ClearState deletes the persisted state file.
func (d *diskStore) ClearState() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if err := os.Remove(d.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	log.Printf("[FS] state cleared path=%s", d.path)
	return nil
}
