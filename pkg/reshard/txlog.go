// pkg/reshard/txlog.go
// Transaction logging for hypergraph-based shard redistribution.
package reshard

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// TxRecord represents a single transaction for resharding analysis.
type TxRecord struct {
	Sender    string    `json:"sender"`
	Receiver  string    `json:"receiver"`
	Timestamp time.Time `json:"timestamp"`
	CrossShard bool     `json:"cross_shard"`
}

// TxLogger logs transactions for later hypergraph analysis.
type TxLogger struct {
	mu       sync.Mutex
	records  []TxRecord
	maxSize  int    // Maximum number of records to keep (last N)
	filePath string // Optional: persist to file
}

// NewTxLogger creates a new transaction logger.
// maxSize is the maximum number of recent transactions to keep for analysis.
func NewTxLogger(maxSize int, filePath string) *TxLogger {
	tl := &TxLogger{
		records:  make([]TxRecord, 0, maxSize),
		maxSize:  maxSize,
		filePath: filePath,
	}

	// Load existing records if file exists
	if filePath != "" {
		tl.loadFromFile()
	}

	return tl
}

// Log records a transaction.
func (tl *TxLogger) Log(sender, receiver string, crossShard bool) {
	tl.mu.Lock()
	defer tl.mu.Unlock()

	record := TxRecord{
		Sender:     sender,
		Receiver:   receiver,
		Timestamp:  time.Now(),
		CrossShard: crossShard,
	}

	tl.records = append(tl.records, record)

	// Keep only last maxSize records
	if len(tl.records) > tl.maxSize {
		tl.records = tl.records[len(tl.records)-tl.maxSize:]
	}

	// Auto-save after every transaction to persist the log
	if tl.filePath != "" {
		tl.saveToFileUnlocked()
	}
}

// GetRecords returns a copy of all logged transactions.
func (tl *TxLogger) GetRecords() []TxRecord {
	tl.mu.Lock()
	defer tl.mu.Unlock()

	result := make([]TxRecord, len(tl.records))
	copy(result, tl.records)
	return result
}

// Count returns the number of logged transactions.
func (tl *TxLogger) Count() int {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return len(tl.records)
}

// CrossShardCount returns the number of cross-shard transactions.
func (tl *TxLogger) CrossShardCount() int {
	tl.mu.Lock()
	defer tl.mu.Unlock()

	count := 0
	for _, r := range tl.records {
		if r.CrossShard {
			count++
		}
	}
	return count
}

// SaveToFile persists the transaction log to disk.
func (tl *TxLogger) SaveToFile() error {
	if tl.filePath == "" {
		return nil
	}

	tl.mu.Lock()
	defer tl.mu.Unlock()

	return tl.saveToFileUnlocked()
}

// saveToFileUnlocked saves without locking (caller must hold lock).
func (tl *TxLogger) saveToFileUnlocked() error {
	if tl.filePath == "" {
		return nil
	}

	// Ensure directory exists
	dir := filepath.Dir(tl.filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	data, err := json.MarshalIndent(tl.records, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(tl.filePath, data, 0644)
}

// loadFromFile loads existing transaction log from disk.
func (tl *TxLogger) loadFromFile() {
	data, err := os.ReadFile(tl.filePath)
	if err != nil {
		return // File doesn't exist or can't be read
	}

	var records []TxRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return
	}

	// Keep only last maxSize
	if len(records) > tl.maxSize {
		records = records[len(records)-tl.maxSize:]
	}

	tl.records = records
}

// Clear removes all logged transactions.
func (tl *TxLogger) Clear() {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.records = tl.records[:0]
}

// Global transaction logger instance
var globalTxLogger *TxLogger
var loggerOnce sync.Once
var loggerNodeID string

// InitGlobalLogger initializes the global logger with a node-specific file path.
// Must be called before any LogTransaction calls.
func InitGlobalLogger(nodeID string) {
	loggerNodeID = nodeID
}

// GetGlobalLogger returns the global transaction logger.
func GetGlobalLogger() *TxLogger {
	loggerOnce.Do(func() {
		// Use node-specific file if nodeID is set, otherwise use default
		filePath := "data/txlog.json"
		if loggerNodeID != "" {
			filePath = fmt.Sprintf("data/txlog-%s.json", loggerNodeID)
		}
		globalTxLogger = NewTxLogger(100000, filePath)
	})
	return globalTxLogger
}

// LogTransaction is a convenience function to log to the global logger.
func LogTransaction(sender, receiver string, crossShard bool) {
	GetGlobalLogger().Log(sender, receiver, crossShard)
}

// LoadAllTxLogs loads and merges transaction logs from all node-specific files.
// It looks for files matching data/txlog-*.json and data/txlog.json
func LoadAllTxLogs(dataDir string) ([]TxRecord, error) {
	var allRecords []TxRecord

	// Try to load the default txlog.json
	defaultPath := filepath.Join(dataDir, "txlog.json")
	if records, err := loadTxLogFile(defaultPath); err == nil {
		allRecords = append(allRecords, records...)
	}

	// Load all node-specific logs (txlog-n1.json, txlog-n2.json, etc.)
	pattern := filepath.Join(dataDir, "txlog-*.json")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return allRecords, err
	}

	for _, path := range matches {
		if records, err := loadTxLogFile(path); err == nil {
			allRecords = append(allRecords, records...)
		}
	}

	// Sort by timestamp and deduplicate
	allRecords = deduplicateRecords(allRecords)

	return allRecords, nil
}

func loadTxLogFile(path string) ([]TxRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var records []TxRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}

	return records, nil
}

// deduplicateRecords removes duplicate records based on sender+receiver+timestamp
func deduplicateRecords(records []TxRecord) []TxRecord {
	seen := make(map[string]bool)
	var result []TxRecord

	for _, r := range records {
		key := fmt.Sprintf("%s:%s:%d", r.Sender, r.Receiver, r.Timestamp.UnixNano())
		if !seen[key] {
			seen[key] = true
			result = append(result, r)
		}
	}

	return result
}
