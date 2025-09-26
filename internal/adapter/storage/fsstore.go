package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/oziev02/25-09-2025/internal/common/logging"
	"github.com/oziev02/25-09-2025/internal/common/util"
	"github.com/oziev02/25-09-2025/internal/domain"
)

type FSStore struct {
	root string
	log  *logging.Logger
	mu   sync.Mutex
}

func NewFSStore(root string, l *logging.Logger) (*FSStore, error) {
	state := filepath.Join(root, "state")
	if err := os.MkdirAll(state, 0o755); err != nil {
		return nil, err
	}
	return &FSStore{root: root, log: l}, nil
}

func (s *FSStore) DataDir() string { return s.root }

func (s *FSStore) snapshotPath() string { return filepath.Join(s.root, "state", "tasks.json") }
func (s *FSStore) eventsPath() string   { return filepath.Join(s.root, "state", "events.log") }

func (s *FSStore) SaveSnapshot(ctx context.Context, tasks map[string]*domain.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := json.MarshalIndent(tasks, "", "  ")
	if err != nil {
		return err
	}
	return util.AtomicWrite(s.snapshotPath(), bytes.NewReader(b), 0o644)
}

func (s *FSStore) AppendEvent(ctx context.Context, ev any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.OpenFile(s.eventsPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	return enc.Encode(ev)
}

func (s *FSStore) Load(ctx context.Context) (map[string]*domain.Task, error) {
	path := s.snapshotPath()
	b, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]*domain.Task{}, nil
		}
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	var tasks map[string]*domain.Task
	if err := json.Unmarshal(b, &tasks); err != nil {
		return nil, err
	}
	return tasks, nil
}
