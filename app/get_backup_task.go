package app

import (
	"context"
	"fmt"

	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// GetBackupTask reads the state of one backup task. The task half of a backup
// lives only in the task manager, so like its sister GetRestore this usecase
// never touches storage, there is nothing to construct and construction
// cannot fail.
type GetBackupTask struct {
	mgr *task.Manager
}

// NewGetBackupTask builds the usecase on the given task manager; the server
// wiring passes the process-local one. That manager's state dies with the
// process — an artifact whose creating process has restarted has no task half
// anymore and is read through GetBackup alone.
func NewGetBackupTask(mgr *task.Manager) *GetBackupTask {
	return &GetBackupTask{mgr: mgr}
}

// GetBackupTaskRequest selects the task to read. Name and ID are alternative
// selectors; the ID wins when both are set, because only the ID can pin down
// one of several tasks that shared the name.
type GetBackupTaskRequest struct {
	Name string
	ID   string
}

// Execute returns the task manager's ID and snapshot of the selected create-
// backup task. An unknown selector — or an ID belonging to a non-backup task —
// returns task.ErrNotFound, not a silent success.
func (uc *GetBackupTask) Execute(_ context.Context, req GetBackupTaskRequest) (string, task.NodeSnapshot, error) {
	if req.Name == "" && req.ID == "" {
		return "", task.NodeSnapshot{}, fmt.Errorf("app: empty backup name and backup id")
	}

	if req.ID != "" {
		snap, err := uc.mgr.Snapshot(req.ID)
		if err != nil {
			return "", task.NodeSnapshot{}, fmt.Errorf("app: get backup task %w", err)
		}
		if snap.Labels[backup.LabelBackupName] == "" {
			return "", task.NodeSnapshot{}, fmt.Errorf("app: get backup task %w", task.ErrNotFound)
		}
		return req.ID, snap, nil
	}

	id, snap, err := uc.mgr.SnapshotByAlias(backupCreateAlias(req.Name))
	if err != nil {
		return "", task.NodeSnapshot{}, fmt.Errorf("app: get backup task %w", err)
	}
	return id, snap, nil
}
