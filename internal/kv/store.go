// Package kv provides the concurrent in-memory key-value store that backs the
// replicated state machine.
package kv

import (
	"encoding/json"
	"fmt"
	"sync"
)

type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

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
