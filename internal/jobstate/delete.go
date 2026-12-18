package jobstate

import (
	"errors"
	"fmt"
	"time"

	"github.com/zilliztech/milvus-backup/internal/tasktree"
)

// DeleteState is the lifecycle of one delete job. It is jobstate's own enum
// rather than anything from the wire format: transports convert at the edge,
// so this package stays free of pb types.
type DeleteState uint32

const (
	DeleteStateInitial DeleteState = iota
	DeleteStateRunning
	DeleteStateSuccess
	DeleteStateFail
)

// DeleteStatus is a point-in-time snapshot of one delete job, projected
// lock-free from its underlying tasktree.Tree.
type DeleteStatus struct {
	ID   string
	Name string

	State        DeleteState
	ErrorMessage string

	StartTime time.Time
	EndTime   time.Time

	// Meter holds the live object discovery (Total), completed deletions
	// (Done), and denominator lock state (TotalExact). Done can briefly exceed
	// Total while TotalExact is false because discovery and deletion run
	// independent listings of the prefix.
	Meter tasktree.Meter
}

// Terminal reports whether the job has settled and the status will not
// change anymore. Transports polling for an outcome wait on this.
func (s DeleteStatus) Terminal() bool {
	return s.State == DeleteStateSuccess || s.State == DeleteStateFail
}

type deleteTask struct {
	id   string
	name string
	tree *tasktree.Tree
}

func (t *deleteTask) snapshot() DeleteStatus {
	snap := t.tree.Snapshot()
	status := DeleteStatus{
		ID:        t.id,
		Name:      t.name,
		State:     mapDeleteState(snap.State),
		StartTime: snap.StartTime,
		EndTime:   snap.EndTime,
	}
	if snap.Error != nil {
		status.ErrorMessage = snap.Error.Error()
	}
	if snap.Meter != nil {
		status.Meter = *snap.Meter
	}
	return status
}

func mapDeleteState(state tasktree.State) DeleteState {
	switch state {
	case tasktree.StatePending:
		return DeleteStateInitial
	case tasktree.StateRunning:
		return DeleteStateRunning
	case tasktree.StateSucceeded:
		return DeleteStateSuccess
	case tasktree.StateFailed, tasktree.StateCanceled:
		return DeleteStateFail
	default:
		return DeleteStateInitial
	}
}

// AddDeleteTask registers one delete job backed by tree. A backup name with a
// delete still in flight is refused, so two jobs cannot shred the same
// directory concurrently; a finished job does not block a retry.
func (s *Store) AddDeleteTask(taskID, backupName string, tree *tasktree.Tree) error {
	if tree == nil {
		return errors.New("jobstate: nil delete task tree")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if existID, ok := s.deleteNameDeleteID[backupName]; ok {
		if exist := s.deleteTask[existID]; exist != nil && !exist.snapshot().Terminal() {
			return fmt.Errorf("%s (existing task %s)", backupName, existID)
		}
	}

	s.deleteTask[taskID] = &deleteTask{
		id:   taskID,
		name: backupName,
		tree: tree,
	}
	s.deleteNameDeleteID[backupName] = taskID

	return nil
}

// GetDeleteTask reads a lock-free snapshot of one delete job.
func (s *Store) GetDeleteTask(taskID string) (DeleteStatus, error) {
	s.mu.RLock()
	task, ok := s.deleteTask[taskID]
	s.mu.RUnlock()
	if !ok {
		return DeleteStatus{}, ErrTaskNotFound
	}

	return task.snapshot(), nil
}
