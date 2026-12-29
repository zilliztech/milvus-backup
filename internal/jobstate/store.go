package jobstate

import (
	"errors"
	"fmt"
	"sync"
)

var ErrTaskNotFound = errors.New("task not found")

var Default = sync.OnceValue(NewStore)

func NewStore() *Store {
	return &Store{
		restoreTask: make(map[string]*restoreTask),
	}
}

type Store struct {
	mu            sync.RWMutex
	restoreLoadMu sync.Mutex
	persistence   storePersistence

	// restoreID -> restoreTask
	restoreTask map[string]*restoreTask
}

// AddRestoreTask registers a new task in memory without accessing persistence.
// Only IDs already present in memory are rejected.
func (m *Store) AddRestoreTask(id string, enableResume bool) (*RestoreTracker, error) {
	m.restoreLoadMu.Lock()
	defer m.restoreLoadMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.restoreTask[id] != nil {
		return nil, fmt.Errorf("%w: task ID %q already exists", ErrRestoreConflict, id)
	}
	task := newRestoreTask(id, enableResume)
	m.attachPersistenceLocked(task)
	m.restoreTask[id] = task
	return &RestoreTracker{task: task}, nil
}

// GetRestoreTask reads a snapshot of one restore job.
func (m *Store) GetRestoreTask(taskID string) (RestoreStatus, error) {
	tr, err := m.loadRestore(taskID, loadForGet)
	if err != nil {
		return RestoreStatus{}, err
	}
	return tr.Snapshot(), nil
}
