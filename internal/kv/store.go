package kv

import (
	"fmt"
	"sync"
)

// OperationType identifies a mutation to the state machine.
type OperationType string

const (
	OpPut    OperationType = "PUT"
	OpDelete OperationType = "DELETE"
)

// Operation describes a mutation that can later be logged and replicated.
// Value is ignored for deletes.
type Operation struct {
	Type  OperationType `json:"type"`
	Key   string        `json:"key"`
	Value string        `json:"value,omitempty"`
}

// Store is safe for concurrent use. Its zero value is an empty store.
// A Store must not be copied after first use.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// Get returns the value and whether the key exists.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Put inserts or replaces a value.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
}

// Delete removes a key. Deleting a missing key has no effect.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

// Apply executes a mutation. Unknown operation types leave the store unchanged.
func (s *Store) Apply(op Operation) error {
	switch op.Type {
	case OpPut:
		s.Put(op.Key, op.Value)
	case OpDelete:
		s.Delete(op.Key)
	default:
		return fmt.Errorf("unknown operation type %q", op.Type)
	}
	return nil
}
