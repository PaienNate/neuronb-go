package northbound

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// PersistedNode is the serialized representation of a northbound node.
type PersistedNode struct {
	Name          string         `json:"name"`
	Plugin        string         `json:"plugin"`
	Params        map[string]any `json:"params,omitempty"`
	Configured    bool           `json:"configured"`
	DesiredActive bool           `json:"desired_active"`
	LogLevel      string         `json:"log_level,omitempty"`
}

// PersistedState holds all durable northbound configuration.
type PersistedState struct {
	Nodes         []PersistedNode `json:"nodes"`
	Subscriptions []Subscription  `json:"subscriptions"`
}

// Store persists northbound nodes, settings, and subscriptions across restarts.
type Store interface {
	Load() (*PersistedState, error)
	Save(state *PersistedState) error
}

// MemoryStore is a thread-safe in-memory Store (default when no persistence is configured).
type MemoryStore struct {
	mu    sync.RWMutex
	state *PersistedState
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{state: &PersistedState{}}
}

func (m *MemoryStore) Load() (*PersistedState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	raw, err := json.Marshal(m.state)
	if err != nil {
		return nil, err
	}
	var cp PersistedState
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func (m *MemoryStore) Save(state *PersistedState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	var cp PersistedState
	if err := json.Unmarshal(raw, &cp); err != nil {
		return err
	}
	m.state = &cp
	return nil
}

// JSONFileStore persists northbound state to a single JSON file using atomic rename.
type JSONFileStore struct {
	mu   sync.Mutex
	path string
}

func NewJSONFileStore(path string) *JSONFileStore {
	return &JSONFileStore{path: path}
}

func (s *JSONFileStore) Load() (*PersistedState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &PersistedState{}, nil
		}
		return nil, err
	}
	var st PersistedState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (s *JSONFileStore) Save(state *PersistedState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
