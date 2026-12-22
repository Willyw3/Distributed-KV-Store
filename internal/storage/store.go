// Single-node store backed by a JSON write-ahead log.
package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"unicode/utf8"

	"github.com/Willyw3/Distributed-KV-Store/internal/kv"
)

// maxRecordSize includes the terminating newline.
const maxRecordSize = 1 << 20

// Store owns the log and the state machine. Open one instance per log file.
// Writes are serialized so disk order and application order agree.
type Store struct {
	mu     sync.RWMutex
	file   *os.File
	state  kv.Store
	failed bool
}

// Open replays the log, removing an incomplete final record if necessary.
// A malformed complete record is an error and is left on disk for inspection.
func Open(path string) (*Store, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open log: %w", err)
	}
	s := &Store{file: f}
	if err := s.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) recover() error {
	reader := bufio.NewReaderSize(s.file, maxRecordSize)
	var offset int64
	for {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			return fmt.Errorf("log record at offset %d exceeds size limit", offset)
		}
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				if err := s.file.Truncate(offset); err != nil {
					return fmt.Errorf("truncate incomplete record: %w", err)
				}
				if err := s.file.Sync(); err != nil {
					return fmt.Errorf("sync truncated log: %w", err)
				}
			}
			if _, err := s.file.Seek(offset, io.SeekStart); err != nil {
				return fmt.Errorf("seek log: %w", err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("read log at offset %d: %w", offset, err)
		}
		var op kv.Operation
		if err := json.Unmarshal(line, &op); err != nil {
			return fmt.Errorf("decode log at offset %d: %w", offset, err)
		}
		if err := s.state.Apply(op); err != nil {
			return fmt.Errorf("apply log at offset %d: %w", offset, err)
		}
		offset += int64(len(line))
	}
}

// Apply persists a mutation before updating the in-memory state.
// After a write or sync error, close and reopen the store to recover the log.
func (s *Store) Apply(op kv.Operation) error {
	if op.Type != kv.OpPut && op.Type != kv.OpDelete {
		return fmt.Errorf("unknown operation type %q", op.Type)
	}
	if !utf8.ValidString(op.Key) || !utf8.ValidString(op.Value) {
		return fmt.Errorf("log keys and values must be valid UTF-8")
	}
	record, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("encode operation: %w", err)
	}
	record = append(record, '\n')
	if len(record) > maxRecordSize {
		return fmt.Errorf("log record exceeds size limit")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || s.failed {
		return fmt.Errorf("store is closed or requires recovery")
	}
	n, err := s.file.Write(record)
	if err != nil || n != len(record) {
		s.failed = true
		if err == nil {
			err = io.ErrShortWrite
		}
		return fmt.Errorf("write log: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		s.failed = true
		return fmt.Errorf("sync log: %w", err)
	}
	return s.state.Apply(op)
}

// Get returns the latest value applied in this process.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state.Get(key)
}

// Close releases the log file. The store cannot accept further writes.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
