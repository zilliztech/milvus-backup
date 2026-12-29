package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestGetBackupTaskExecute(t *testing.T) {
	mgr := task.NewManager()
	submitBackup := func(id, name string) {
		t.Helper()
		tree, err := task.NewTree(task.LeafFunc("backup", func(context.Context) error { return nil }).
			WithLabels(task.Labels{backup.LabelBackupName: name}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit(id, tree, task.WithAlias(backupCreateAlias(name))))
		_, err = mgr.Wait(context.Background(), id)
		require.NoError(t, err)
	}
	submitBackup("task-1", "backup1")
	submitBackup("task-2", "backup2")

	// A non-backup task (e.g. delete) carries no backup_name label and must not
	// be returned by GetBackupTask even when looked up by its task ID.
	otherTree, err := task.NewTree(task.LeafFunc("delete", func(context.Context) error { return nil }))
	require.NoError(t, err)
	require.NoError(t, mgr.Submit("delete-1", otherTree))
	_, err = mgr.Wait(context.Background(), "delete-1")
	require.NoError(t, err)

	uc := NewGetBackupTask(mgr)

	tests := []struct {
		name      string
		req       GetBackupTaskRequest
		wantID    string
		wantName  string
		wantErr   bool
		wantErrIs error
	}{
		{"ByName", GetBackupTaskRequest{Name: "backup1"}, "task-1", "backup1", false, nil},
		{"ByID", GetBackupTaskRequest{ID: "task-1"}, "task-1", "backup1", false, nil},
		{"IDWinsOverName", GetBackupTaskRequest{ID: "task-1", Name: "backup2"}, "task-1", "backup1", false, nil},
		{"NonBackupTaskIDIsNotFound", GetBackupTaskRequest{ID: "delete-1"}, "", "", true, task.ErrNotFound},
		{"UnknownNameIsNotFound", GetBackupTaskRequest{Name: "unknown"}, "", "", true, task.ErrNotFound},
		{"UnknownIDIsNotFound", GetBackupTaskRequest{ID: "unknown"}, "", "", true, task.ErrNotFound},
		{"RejectsEmptyNameAndID", GetBackupTaskRequest{}, "", "", true, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, snap, err := uc.Execute(context.Background(), tt.req)
			if tt.wantErr {
				require.Error(t, err)
				if tt.wantErrIs != nil {
					assert.ErrorIs(t, err, tt.wantErrIs)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantID, id)
			assert.Equal(t, tt.wantName, snap.Labels[backup.LabelBackupName])
		})
	}
}
