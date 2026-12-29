package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// stubGetBackup stands in for app.GetBackup: a canned artifact read, the
// name it was called with, the params its constructor received, and a call
// count so tests can assert whether the handler reached the action at all.
type stubGetBackup struct {
	name   string
	params *cfg.Config
	info   *backuppb.BackupInfo
	size   int64
	err    error
	calls  int
}

func (s *stubGetBackup) Execute(_ context.Context, name string) (*backuppb.BackupInfo, int64, error) {
	s.name = name
	s.calls++
	return s.info, s.size, s.err
}

// stubGetBackupTask is the task-half counterpart of stubGetBackup, standing
// in for app.GetBackupTask. A nil snap answers err, like the manager does
// for a task that was never registered.
type stubGetBackupTask struct {
	req    app.GetBackupTaskRequest
	taskID string
	snap   *task.NodeSnapshot
	err    error
	calls  int
}

func (s *stubGetBackupTask) Execute(_ context.Context, req app.GetBackupTaskRequest) (string, task.NodeSnapshot, error) {
	s.req = req
	s.calls++
	if s.snap == nil {
		return "", task.NodeSnapshot{}, s.err
	}
	return s.taskID, *s.snap, nil
}

// withGetBackup wires the stub as the artifact usecase. newErr simulates the
// client-construction failure, which happens before any Execute call.
func withGetBackup(stub *stubGetBackup, newErr error) Option {
	return func(c *config) {
		c.newGetBackup = func(_ context.Context, params *cfg.Config) (getBackupUC, error) {
			stub.params = params
			return stub, newErr
		}
	}
}

// withGetBackupTask is the task-half counterpart of withGetBackup.
func withGetBackupTask(stub *stubGetBackupTask, newErr error) Option {
	return func(c *config) {
		c.newGetBackupTask = func() (getBackupTaskUC, error) {
			return stub, newErr
		}
	}
}

// noBackupTask wires the common post-restart case: no task is known for any
// selector.
func noBackupTask() Option {
	return withGetBackupTask(&stubGetBackupTask{err: task.ErrNotFound}, nil)
}

func getBackup(t *testing.T, s *Server, query string) apiv1.BackupInfoResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/get_backup"+query, nil)
	s.engine.ServeHTTP(w, req)

	var resp apiv1.BackupInfoResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleGetBackup(t *testing.T) {
	t.Run("PathParameterForksConfig", func(t *testing.T) {
		// The v1 path parameter is applied as a config override, not sent
		// through the selector-only request.
		backup := &stubGetBackup{info: &backuppb.BackupInfo{Name: "backup1"}}
		s := newLoadedTestServer(t, withGetBackup(backup, nil), noBackupTask())

		resp := getBackup(t, s, "?backup_name=backup1&path=other")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		require.NotNil(t, backup.params)
		assert.Equal(t, "other", backup.params.Backup.Storage.RootPath.Val)
		// The fork, not the server's own config, reaches the usecase.
		assert.NotSame(t, s.params, backup.params)
		// The server's own config stays on the default root path.
		assert.Equal(t, "backup", s.params.Backup.Storage.RootPath.Val)
	})

	cases := []struct {
		name      string
		query     string
		backup    stubGetBackup
		task      stubGetBackupTask
		wantCode  backuppb.ResponseCode
		wantCalls int
		check     func(t *testing.T, s *Server, resp apiv1.BackupInfoResponse, backup *stubGetBackup, task *stubGetBackupTask)
	}{
		{
			name:      "ArtifactWithoutTask",
			query:     "?backup_name=backup1",
			backup:    stubGetBackup{info: &backuppb.BackupInfo{Name: "backup1", Size: 100}, size: 42},
			task:      stubGetBackupTask{err: task.ErrNotFound},
			wantCode:  backuppb.ResponseCode_Success,
			wantCalls: 1,
			check: func(t *testing.T, s *Server, resp apiv1.BackupInfoResponse, backup *stubGetBackup, _ *stubGetBackupTask) {
				require.NotNil(t, resp.Data)
				assert.Equal(t, "backup1", resp.Data.Name)
				assert.Equal(t, int64(100), resp.Data.Size)
				assert.Same(t, s.params, backup.params)
			},
		},
		{
			name:   "InFlightTaskWithoutArtifact",
			query:  "?backup_name=backup1",
			backup: stubGetBackup{err: app.ErrBackupNotFound},
			task: stubGetBackupTask{
				taskID: "task-1",
				snap: &task.NodeSnapshot{
					Name:   "backup",
					State:  task.StateRunning,
					Labels: task.Labels{backup.LabelBackupName: "backup1"},
				},
			},
			wantCode:  backuppb.ResponseCode_Success,
			wantCalls: 1,
			check: func(t *testing.T, _ *Server, resp apiv1.BackupInfoResponse, _ *stubGetBackup, _ *stubGetBackupTask) {
				require.NotNil(t, resp.Data)
				assert.Equal(t, "backup1", resp.Data.Name)
				assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_EXECUTING, resp.Data.StateCode)
				assert.Zero(t, resp.Data.Size)
				assert.Zero(t, resp.Data.StartTime)
				assert.Zero(t, resp.Data.EndTime)
			},
		},
		{
			name:   "SuccessTaskWithoutArtifactFails",
			query:  "?backup_name=backup1",
			backup: stubGetBackup{err: app.ErrBackupNotFound},
			task: stubGetBackupTask{
				taskID: "task-1",
				snap: &task.NodeSnapshot{
					Name:   "backup",
					State:  task.StateSucceeded,
					Labels: task.Labels{backup.LabelBackupName: "backup1"},
				},
			},
			wantCode:  backuppb.ResponseCode_Fail,
			wantCalls: 1,
			check: func(t *testing.T, _ *Server, resp apiv1.BackupInfoResponse, _ *stubGetBackup, _ *stubGetBackupTask) {
				assert.Contains(t, resp.GetMsg(), "meta is missing")
			},
		},
		{
			name:      "NeitherHalfExistsIsNotFound",
			query:     "?backup_name=backup1",
			backup:    stubGetBackup{err: app.ErrBackupNotFound},
			task:      stubGetBackupTask{err: task.ErrNotFound},
			wantCode:  backuppb.ResponseCode_Fail,
			wantCalls: 1,
			check: func(t *testing.T, _ *Server, resp apiv1.BackupInfoResponse, _ *stubGetBackup, _ *stubGetBackupTask) {
				assert.Contains(t, resp.GetMsg(), "backup1")
				assert.Contains(t, resp.GetMsg(), "not found")
			},
		},
		{
			name:   "IDResolvesBackupNameThroughTask",
			query:  "?backup_id=task-1",
			backup: stubGetBackup{info: &backuppb.BackupInfo{Name: "backup1"}},
			task: stubGetBackupTask{
				taskID: "task-1",
				snap: &task.NodeSnapshot{
					Name:   "backup",
					State:  task.StateSucceeded,
					Labels: task.Labels{backup.LabelBackupName: "backup1"},
				},
			},
			wantCode:  backuppb.ResponseCode_Success,
			wantCalls: 1,
			check: func(t *testing.T, _ *Server, _ apiv1.BackupInfoResponse, backup *stubGetBackup, task *stubGetBackupTask) {
				assert.Equal(t, app.GetBackupTaskRequest{ID: "task-1"}, task.req)
				assert.Equal(t, "backup1", backup.name)
			},
		},
		{
			name:      "UnknownIDFailsWithoutReadingArtifact",
			query:     "?backup_id=task-1",
			backup:    stubGetBackup{info: &backuppb.BackupInfo{Name: "backup1"}},
			task:      stubGetBackupTask{err: task.ErrNotFound},
			wantCode:  backuppb.ResponseCode_Fail,
			wantCalls: 0,
		},
		{
			name:      "TaskLookupFailureByNameFails",
			query:     "?backup_name=backup1",
			backup:    stubGetBackup{info: &backuppb.BackupInfo{Name: "backup1"}},
			task:      stubGetBackupTask{err: errors.New("manager closed")},
			wantCode:  backuppb.ResponseCode_Fail,
			wantCalls: 0,
			check: func(t *testing.T, _ *Server, resp apiv1.BackupInfoResponse, _ *stubGetBackup, _ *stubGetBackupTask) {
				assert.Contains(t, resp.GetMsg(), "manager closed")
			},
		},
		{
			name:      "ArtifactReadFailureFails",
			query:     "?backup_name=backup1",
			backup:    stubGetBackup{err: errors.New("connection closed")},
			task:      stubGetBackupTask{err: task.ErrNotFound},
			wantCode:  backuppb.ResponseCode_Fail,
			wantCalls: 1,
			check: func(t *testing.T, _ *Server, resp apiv1.BackupInfoResponse, _ *stubGetBackup, _ *stubGetBackupTask) {
				assert.Contains(t, resp.GetMsg(), "connection closed")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backup := tc.backup
			task := tc.task
			s := newTestServer(t, withGetBackup(&backup, nil), withGetBackupTask(&task, nil))

			resp := getBackup(t, s, tc.query)

			assert.Equal(t, tc.wantCode, resp.GetCode())
			assert.Equal(t, tc.wantCalls, backup.calls)
			if tc.check != nil {
				tc.check(t, s, resp, &backup, &task)
			}
		})
	}
}
