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
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// withStartDelete wires the delete seam over an isolated in-memory task.Manager:
// startErr simulates an admission failure (unreadable meta, duplicate name),
// runErr is what the background task settles on.
func withStartDelete(startErr, runErr error) Option {
	return func(c *config) {
		c.taskMgr = task.NewManager()
		c.startDelete = func(_ context.Context, _ *cfg.Config, mgr *task.Manager, req app.DeleteBackupRequest) error {
			if startErr != nil {
				return startErr
			}
			tree, err := task.NewTree(task.LeafFunc(req.BackupName, func(context.Context) error {
				return runErr
			}))
			if err != nil {
				return err
			}
			return mgr.Submit(req.TaskID, tree, task.WithExclusiveKey("backup:"+req.BackupName))
		}
	}
}

func delBackup(t *testing.T, s *Server, query string) apiv1.DeleteBackupResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete, "/api/v1/delete"+query, nil)
	s.engine.ServeHTTP(w, req)

	var resp apiv1.DeleteBackupResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleDeleteBackup(t *testing.T) {
	t.Run("AnswersWithTheFailedStatusTheTaskSettledOn", func(t *testing.T) {
		s := newTestServer(t, withStartDelete(nil, errors.New("connection closed")))

		resp := delBackup(t, s, "?backup_name=backup1")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "connection closed")
	})

	t.Run("AnswersFailWhenAdmissionRefuses", func(t *testing.T) {
		s := newTestServer(t, withStartDelete(errors.New("stat denied"), nil))

		resp := delBackup(t, s, "?backup_name=backup1")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "stat denied")
	})
}
