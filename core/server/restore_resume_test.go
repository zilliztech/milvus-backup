package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
)

func TestReadRestoreControl(t *testing.T) {
	e := echo.New()

	tests := []struct {
		name    string
		body    string
		want    apiv1.RestoreControlRequest
		wantErr string
	}{
		{
			name: "ValidRequest",
			body: `{"id":"task-1","requestId":"rid-1"}`,
			want: apiv1.RestoreControlRequest{ID: "task-1", RequestID: "rid-1"},
		},
		{
			name:    "EmptyID",
			body:    `{}`,
			wantErr: "empty restore id",
		},
		{
			name:    "UnknownField",
			body:    `{"id":"x","strategy":"per_seg"}`,
			wantErr: "unknown field",
		},
		{
			name:    "UnknownPersistenceField",
			body:    `{"id":"x","persistence":{"type":"local"}}`,
			wantErr: "unknown field",
		},
		{
			name:    "TrailingJSON",
			body:    `{"id":"x"}{}`,
			wantErr: "expected one JSON object",
		},
		{
			name:    "MalformedJSON",
			body:    `{invalid`,
			wantErr: "invalid character",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			c := e.NewContext(req, httptest.NewRecorder())

			got, err := readRestoreControl(c)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRestoreControlError(t *testing.T) {
	e := echo.New()

	tests := []struct {
		name     string
		err      error
		wantCode int
	}{
		{
			name:     "GenericErrorReturns400",
			err:      errors.New("empty restore id"),
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "TaskNotFoundReturns404",
			err:      fmt.Errorf("lookup: %w", jobstate.ErrTaskNotFound),
			wantCode: http.StatusNotFound,
		},
		{
			name:     "ConflictReturns409",
			err:      fmt.Errorf("resume: %w", jobstate.ErrRestoreConflict),
			wantCode: http.StatusConflict,
		},
		{
			name:     "PersistenceErrorReturns500",
			err:      fmt.Errorf("save: %w", jobstate.ErrPersistence),
			wantCode: http.StatusInternalServerError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c := e.NewContext(httptest.NewRequest(http.MethodPost, "/", nil), w)

			require.NoError(t, restoreControlError(c, tc.err))
			assert.Equal(t, tc.wantCode, w.Code)
			var body map[string]string
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			assert.Equal(t, tc.err.Error(), body["error"])
		})
	}
}

func TestRestoreControlHTTP(t *testing.T) {
	s := newTestServer(t)
	post := func(route, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/"+route, strings.NewReader(body)))
		return w
	}

	for _, route := range []string{"resume_restore", "cleanup_failed_restore"} {
		assert.Equal(t, http.StatusBadRequest, post(route, `{}`).Code)
		assert.Equal(t, http.StatusNotFound, post(route, `{"id":"missing"}`).Code)
	}

	id := uuid.NewString()
	tr, err := jobstate.Default().AddRestoreTask(id, true)
	require.NoError(t, err)
	require.NotNil(t, tr)
	tr.SavePlan(&restoreplan.Plan{})
	tr.SetFail(assert.AnError)

	w := post("cleanup_failed_restore", `{"id":"`+id+`","requestId":"rid-1"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var resp apiv1.RestoreBackupResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "rid-1", resp.RequestId)
	assert.Equal(t, backuppb.ResponseCode_Success, resp.Code)
	assert.Equal(t, "success", resp.Msg)
	require.NotNil(t, resp.Data)
	assert.Equal(t, id, resp.Data.Id)
	assert.Equal(t, backuppb.RestoreTaskStateCode_FAILED_CLEANED, resp.Data.StateCode)
	assert.True(t, resp.Data.EnableResume)

	// A cleaned task cannot be resumed.
	assert.Equal(t, http.StatusConflict, post("resume_restore", `{"id":"`+id+`"}`).Code)
}
