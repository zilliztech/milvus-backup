package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

// stubDeleteJob stands in for app.DeleteJob: Run does nothing and Wait
// serves the canned status, because the handler answers from what Wait
// returns, not from Run.
type stubDeleteJob struct {
	status jobstate.DeleteStatus
}

func (s *stubDeleteJob) Run(context.Context) {}

func (s *stubDeleteJob) Wait(context.Context) (jobstate.DeleteStatus, error) {
	return s.status, nil
}

// withDeleteJob wires the delete seam: newErr simulates a registration
// failure (unreadable meta, duplicate name), status is what the job settles
// on and the handler should answer with.
func withDeleteJob(newErr error, status jobstate.DeleteStatus) Option {
	return func(c *config) {
		c.newDeleteJob = func(context.Context, *cfg.Config, app.DeleteBackupRequest) (deleteJob, error) {
			return &stubDeleteJob{status: status}, newErr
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
	t.Run("AnswersWithTheFailedStatusTheJobSettledOn", func(t *testing.T) {
		failStatus := jobstate.DeleteStatus{
			State:        jobstate.DeleteStateFail,
			ErrorMessage: "connection closed",
		}
		s := newTestServer(t, withDeleteJob(nil, failStatus))

		resp := delBackup(t, s, "?backup_name=backup1")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "connection closed")
	})
}
