// Package kv provides the concurrent in-memory key-value store that backs the
// replicated state machine.
package kv

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Store is an in-memory key-value map that is safe for concurrent use.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

// Put sets key to value.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Get returns the value for key and whether the key exists.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Delete removes key; deleting a missing key does nothing.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

// Snapshot encodes every key and value as JSON.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	data := make(map[string]string, len(s.data))
	for key, value := range s.data {
		data[key] = value
	}
	s.mu.RUnlock()

	encoded, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("encode KV snapshot: %w", err)
	}
	return encoded, nil
}

// RestoreSnapshot replaces the whole map with the contents of a Snapshot.
func (s *Store) RestoreSnapshot(data []byte) error {
	var restored map[string]string
	if err := json.Unmarshal(data, &restored); err != nil {
		return fmt.Errorf("decode KV snapshot: %w", err)
	}
	if restored == nil {
		restored = make(map[string]string)
	}
	s.mu.Lock()
	s.data = restored
	s.mu.Unlock()
	return nil
}
