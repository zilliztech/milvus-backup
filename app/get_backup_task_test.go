package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func TestGetBackupTaskExecute(t *testing.T) {
	mgr := jobstate.NewStore()
	_, err := mgr.AddBackupTask("task-1", "backup1")
	require.NoError(t, err)
	_, err = mgr.AddBackupTask("task-2", "backup2")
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
		{"UnknownNameIsTaskNotFound", GetBackupTaskRequest{Name: "unknown"}, "", "", true, jobstate.ErrTaskNotFound},
		{"UnknownIDIsTaskNotFound", GetBackupTaskRequest{ID: "unknown"}, "", "", true, jobstate.ErrTaskNotFound},
		{"RejectsEmptyNameAndID", GetBackupTaskRequest{}, "", "", true, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task, err := uc.Execute(context.Background(), tt.req)
			if tt.wantErr {
				require.Error(t, err)
				if tt.wantErrIs != nil {
					assert.ErrorIs(t, err, tt.wantErrIs)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantID, task.ID)
			assert.Equal(t, tt.wantName, task.Name)
		})
	}
}
