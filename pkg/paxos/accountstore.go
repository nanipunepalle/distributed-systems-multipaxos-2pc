// pkg/paxos/accountstore.go
package paxos

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	bolt "go.etcd.io/bbolt"
)

var accountsBucket = []byte("accounts")

// AccountStore provides persistent key-value storage for account balances using bbolt.
type AccountStore struct {
	db     *bolt.DB
	nodeID string
}

// NewAccountStore creates a new bbolt-based account store.
// dbPath should be like "data/n1/accounts.db"
func NewAccountStore(dataDir, nodeID string) (*AccountStore, error) {
	// Ensure directory exists
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	dbPath := filepath.Join(dataDir, "accounts.db")
	// Use NoSync for performance - trades durability for speed
	// In production, you might want to disable this or use NoFreelistSync instead
	opts := &bolt.Options{
		NoSync: true, // Skip fsync for better performance
	}
	db, err := bolt.Open(dbPath, 0600, opts)
	if err != nil {
		return nil, fmt.Errorf("open bbolt db: %w", err)
	}

	// Create the accounts bucket if it doesn't exist
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(accountsBucket)
		return err
	})
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("create accounts bucket: %w", err)
	}

	return &AccountStore{
		db:     db,
		nodeID: nodeID,
	}, nil
}

// Close closes the database.
func (s *AccountStore) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// Get retrieves the balance for an account. Returns (balance, exists).
func (s *AccountStore) Get(accountID string) (int64, bool) {
	var balance int64
	var exists bool

	s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return nil
		}
		val := b.Get([]byte(accountID))
		if val != nil {
			balance = bytesToInt64(val)
			exists = true
		}
		return nil
	})

	return balance, exists
}

// Set stores the balance for an account.
func (s *AccountStore) Set(accountID string, balance int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return fmt.Errorf("accounts bucket not found")
		}
		return b.Put([]byte(accountID), int64ToBytes(balance))
	})
}

// Delete removes an account from the store.
func (s *AccountStore) Delete(accountID string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return fmt.Errorf("accounts bucket not found")
		}
		return b.Delete([]byte(accountID))
	})
}

// Update atomically updates an account balance.
// The updateFn receives the current balance (0 if not exists) and returns the new balance.
func (s *AccountStore) Update(accountID string, updateFn func(current int64) int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return fmt.Errorf("accounts bucket not found")
		}

		var current int64
		val := b.Get([]byte(accountID))
		if val != nil {
			current = bytesToInt64(val)
		}

		newVal := updateFn(current)
		return b.Put([]byte(accountID), int64ToBytes(newVal))
	})
}

// InitShard initializes accounts for a shard range with initial balance.
// This clears existing data and creates accounts from start to end (inclusive).
func (s *AccountStore) InitShard(start, end int, initBalance int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		// Delete and recreate the bucket to clear existing data
		if err := tx.DeleteBucket(accountsBucket); err != nil && err != bolt.ErrBucketNotFound {
			return err
		}
		b, err := tx.CreateBucket(accountsBucket)
		if err != nil {
			return err
		}

		// Initialize accounts in the range
		for i := start; i <= end; i++ {
			key := []byte(strconv.Itoa(i))
			if err := b.Put(key, int64ToBytes(initBalance)); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetAll returns all accounts as a map (for debugging/inspection).
func (s *AccountStore) GetAll() map[string]int64 {
	result := make(map[string]int64)

	s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return nil
		}
		return b.ForEach(func(k, v []byte) error {
			result[string(k)] = bytesToInt64(v)
			return nil
		})
	})

	return result
}

// GetModified returns balances for specific accounts (for PrintDB).
func (s *AccountStore) GetModified(accountIDs []string) map[string]int64 {
	result := make(map[string]int64)

	s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return nil
		}
		for _, id := range accountIDs {
			val := b.Get([]byte(id))
			if val != nil {
				result[id] = bytesToInt64(val)
			}
		}
		return nil
	})

	return result
}

// BatchUpdate performs multiple account updates atomically.
func (s *AccountStore) BatchUpdate(updates map[string]int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return fmt.Errorf("accounts bucket not found")
		}
		for accountID, balance := range updates {
			if err := b.Put([]byte(accountID), int64ToBytes(balance)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Transfer atomically transfers amount from sender to receiver.
// Returns (success, error) - success is false if insufficient funds.
// This uses a single bbolt transaction for both updates.
func (s *AccountStore) Transfer(sender, receiver string, amount int64) (bool, error) {
	var success bool
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b == nil {
			return fmt.Errorf("accounts bucket not found")
		}

		// Get sender balance
		senderVal := b.Get([]byte(sender))
		var senderBal int64
		if senderVal != nil {
			senderBal = bytesToInt64(senderVal)
		}

		// Check sufficient funds
		if senderBal < amount {
			success = false
			return nil // Not an error, just insufficient funds
		}

		// Get receiver balance
		receiverVal := b.Get([]byte(receiver))
		var receiverBal int64
		if receiverVal != nil {
			receiverBal = bytesToInt64(receiverVal)
		}

		// Update both balances atomically
		if err := b.Put([]byte(sender), int64ToBytes(senderBal-amount)); err != nil {
			return err
		}
		if err := b.Put([]byte(receiver), int64ToBytes(receiverBal+amount)); err != nil {
			return err
		}

		success = true
		return nil
	})
	return success, err
}

// Count returns the number of accounts in the store.
func (s *AccountStore) Count() int {
	var count int
	s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(accountsBucket)
		if b != nil {
			count = b.Stats().KeyN
		}
		return nil
	})
	return count
}

// Helper functions for int64 <-> bytes conversion
func int64ToBytes(val int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(val))
	return buf
}

func bytesToInt64(buf []byte) int64 {
	if len(buf) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(buf))
}
