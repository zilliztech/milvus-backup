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
)

// stubListBackups stands in for app.ListBackups: canned data or errors, and a
// call count so tests can assert whether the handler reached the action at
// all.
type stubListBackups struct {
	summaries  []app.BackupSummary
	executeErr error
	calls      int
}

func (s *stubListBackups) Execute(_ context.Context) ([]app.BackupSummary, error) {
	s.calls++
	return s.summaries, s.executeErr
}

// withListBackups wires the stub as the list usecase. newErr simulates the
// client-construction failure, which happens before any Execute call.
func withListBackups(stub *stubListBackups, newErr error) Option {
	return func(c *config) {
		c.newListBackups = func(context.Context, *cfg.Config) (listBackupsUC, error) {
			return stub, newErr
		}
	}
}

func getList(t *testing.T, s *Server, query string) apiv1.ListBackupsResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/list"+query, nil)
	s.engine.ServeHTTP(w, req)

	var resp apiv1.ListBackupsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleListBackups(t *testing.T) {
	t.Run("RejectsDeprecatedCollectionName", func(t *testing.T) {
		stub := &stubListBackups{}
		s := newTestServer(t, withListBackups(stub, nil))

		resp := getList(t, s, "?collection_name=books")

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "deprecated")
		assert.Zero(t, stub.calls)
	})

	t.Run("MapsExecuteErrorToFail", func(t *testing.T) {
		stub := &stubListBackups{executeErr: errors.New("root unreadable")}
		s := newTestServer(t, withListBackups(stub, nil))

		resp := getList(t, s, "")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "root unreadable")
		assert.Equal(t, 1, stub.calls)
	})
}
