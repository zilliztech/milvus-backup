package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/log"
)

var (
	ErrNotFound = errors.New("task: not found")
	ErrConflict = errors.New("task: conflict")
)

// DefaultManager returns the process-wide task Manager singleton.
var DefaultManager = sync.OnceValue(NewManager)

type submitConfig struct {
	exclusiveKey string
	alias        string
}

// SubmitOption configures how a Tree is admitted into a Manager.
type SubmitOption func(*submitConfig)

// WithExclusiveKey refuses submission with ErrConflict while another unsettled
// task in the manager holds the same non-empty key. Once that task settles, the
// key is released automatically for retries or subsequent operations.
func WithExclusiveKey(key string) SubmitOption {
	return func(c *submitConfig) {
		c.exclusiveKey = key
	}
}

// WithAlias indexes the submitted task under a non-exclusive lookup key so
// callers can retrieve the latest submission via SnapshotByAlias without
// knowing its task ID.
func WithAlias(key string) SubmitOption {
	return func(c *submitConfig) {
		c.alias = key
	}
}

type managedEntry struct {
	id   string
	tree *Tree
	done chan struct{}
}

func (e *managedEntry) settled() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}

func (e *managedEntry) run() {
	defer close(e.done)

	logger := log.L().With(
		zap.String("task_id", e.id),
		zap.String("tree", e.tree.root.nodeName()),
	)
	logger.Info("start task")
	start := time.Now()
	if err := e.tree.Run(context.Background()); err != nil {
		logger.Error("task fail", zap.Error(err))
		return
	}
	logger.Info("task done", zap.Duration("cost", time.Since(start)))
}

// Manager hosts running and settled task trees indexed by task ID.
type Manager struct {
	mu        sync.RWMutex
	entries   map[string]*managedEntry
	exclusive map[string]string
	aliases   map[string]string
}

// NewManager constructs an empty Manager.
func NewManager() *Manager {
	return &Manager{
		entries:   make(map[string]*managedEntry),
		exclusive: make(map[string]string),
		aliases:   make(map[string]string),
	}
}

// Submit registers tree under id and starts executing it in a detached
// background goroutine.
func (m *Manager) Submit(id string, tree *Tree, opts ...SubmitOption) error {
	if id == "" {
		return errors.New("task: empty task id")
	}
	if tree == nil || tree.root == nil {
		return errors.New("task: nil task tree")
	}

	var cfg submitConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if exist, ok := m.entries[id]; ok && !exist.settled() {
		return fmt.Errorf("%w: task %q is already running", ErrConflict, id)
	}
	if cfg.exclusiveKey != "" {
		if existID, ok := m.exclusive[cfg.exclusiveKey]; ok {
			if exist := m.entries[existID]; exist != nil && !exist.settled() {
				return fmt.Errorf("%w: %s (existing task %s)", ErrConflict, cfg.exclusiveKey, existID)
			}
		}
	}

	entry := &managedEntry{
		id:   id,
		tree: tree,
		done: make(chan struct{}),
	}
	m.entries[id] = entry
	if cfg.exclusiveKey != "" {
		m.exclusive[cfg.exclusiveKey] = id
	}
	if cfg.alias != "" {
		m.aliases[cfg.alias] = id
	}

	go entry.run()

	return nil
}

// Snapshot returns a lock-free point-in-time snapshot of the task tree
// registered under id.
func (m *Manager) Snapshot(id string) (NodeSnapshot, error) {
	m.mu.RLock()
	entry, ok := m.entries[id]
	m.mu.RUnlock()
	if !ok {
		return NodeSnapshot{}, ErrNotFound
	}

	return entry.tree.Snapshot(), nil
}

// SnapshotByAlias returns the task ID and lock-free point-in-time snapshot of
// the latest task registered under alias via WithAlias.
func (m *Manager) SnapshotByAlias(alias string) (string, NodeSnapshot, error) {
	m.mu.RLock()
	id, ok := m.aliases[alias]
	var entry *managedEntry
	if ok {
		entry, ok = m.entries[id]
	}
	m.mu.RUnlock()
	if !ok || entry == nil {
		return "", NodeSnapshot{}, ErrNotFound
	}

	return id, entry.tree.Snapshot(), nil
}

// Wait blocks until the task tree under id settles or ctx is done, and returns
// its terminal snapshot. Abandoning ctx stops only the wait; the background
// execution continues to completion.
func (m *Manager) Wait(ctx context.Context, id string) (NodeSnapshot, error) {
	m.mu.RLock()
	entry, ok := m.entries[id]
	m.mu.RUnlock()
	if !ok {
		return NodeSnapshot{}, ErrNotFound
	}

	select {
	case <-ctx.Done():
		return NodeSnapshot{}, ctx.Err()
	case <-entry.done:
		return entry.tree.Snapshot(), nil
	}
}
