package store

import "sync"

type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func (s *Store) SetStore(key, value string) {
	s.mu.Lock()

	defer s.mu.Unlock()

	s.data[key] = value
}

func (s *Store) GetStore(key string) (string, bool) {
	s.mu.RLock()

	defer s.mu.RUnlock()

	value, exists := s.data[key]

	return value, exists
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

func (s *Store) DeleteStore(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.data, key)
}

//Go maps are not safe for concurrent reads and writes without synchronization.
