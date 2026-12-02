package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

// stubGetRestore stands in for app.GetRestore: a canned snapshot, the id it
// was called with, and a call count so tests can assert whether the handler
// reached the action at all.
type stubGetRestore struct {
	id         string
	status     jobstate.RestoreStatus
	executeErr error
	calls      int
}

func (s *stubGetRestore) Execute(_ context.Context, id string) (jobstate.RestoreStatus, error) {
	s.id = id
	s.calls++
	return s.status, s.executeErr
}

// withGetRestore wires the stub as the get-restore usecase.
func withGetRestore(stub *stubGetRestore, newErr error) Option {
	return func(c *config) {
		c.newGetRestore = func() (getRestoreUC, error) {
			return stub, newErr
		}
	}
}

func getRestore(t *testing.T, s *Server, query, requestID string) apiv1.RestoreBackupResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/get_restore"+query, nil)
	if requestID != "" {
		req.Header.Set("request_id", requestID)
	}
	s.engine.ServeHTTP(w, req)

	var resp apiv1.RestoreBackupResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleGetRestore(t *testing.T) {
	t.Run("MapsExecuteErrorToFail", func(t *testing.T) {
		stub := &stubGetRestore{
			executeErr: fmt.Errorf("app: get restore task task-1: %w", jobstate.ErrTaskNotFound),
		}
		s := newTestServer(t, withGetRestore(stub, nil))

		resp := getRestore(t, s, "?id=task-1", "")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "task not found")
		assert.Equal(t, 1, stub.calls)
	})
}
