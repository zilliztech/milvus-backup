package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/backup"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

// stubBackupJob stands in for *app.BackupJob: a canned settlement status and a
// ran flag recording whether Run was invoked. A stub without a status settles
// Initial, which the sync handler does not read as failure.
type stubBackupJob struct {
	status jobstate.BackupStatus
	ran    bool
}

func (j *stubBackupJob) Run(context.Context) {
	j.ran = true
}

func (j *stubBackupJob) Wait(context.Context) (jobstate.BackupStatus, error) {
	return j.status, nil
}

// stubCreateFactory stands in for the job factory: the params and request it
// was called with, a canned construction error, and a call count so tests can
// assert whether the handler reached the action at all.
type stubCreateFactory struct {
	params *cfg.Config
	req    app.CreateBackupRequest
	newErr error
	job    stubBackupJob
	calls  int
}

// withCreateBackup wires the stub as the job factory. newErr simulates a
// construction failure — client build, preflight or registration — which
// happens before any job runs.
func withCreateBackup(stub *stubCreateFactory) Option {
	return func(c *config) {
		c.newBackupJob = func(_ context.Context, params *cfg.Config, req app.CreateBackupRequest) (app.AsyncJob[jobstate.BackupStatus], error) {
			stub.params = params
			stub.req = req
			stub.calls++
			if stub.newErr != nil {
				return nil, stub.newErr
			}
			return &stub.job, nil
		}
	}
}

func postBackup(t *testing.T, s *Server, body, requestID string) apiv1.BackupInfoResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/create", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if requestID != "" {
		req.Header.Set("request_id", requestID)
	}
	s.engine.ServeHTTP(w, req)

	var resp apiv1.BackupInfoResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleCreateBackup(t *testing.T) {
	t.Run("SyncRunsTheJob", func(t *testing.T) {
		stub := &stubCreateFactory{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "success", resp.GetMsg())
		assert.Equal(t, "backup1", stub.req.Option.BackupName)
		assert.Equal(t, "rid-1", stub.req.TaskID)
		assert.Equal(t, backup.StrategyAuto, stub.req.Option.Strategy)
		assert.Equal(t, 1, stub.calls)
		assert.True(t, stub.job.ran)
		// No backup_root_path: the config travels to the job untouched.
		assert.Same(t, s.params, stub.params)
	})

	t.Run("RejectsInvalidNameWithoutBuildingAJob", func(t *testing.T) {
		stub := &stubCreateFactory{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"bad name"}`, "")

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "whitespace")
		assert.Zero(t, stub.calls)
	})

	t.Run("RejectsEmptyNameWithoutBuildingAJob", func(t *testing.T) {
		stub := &stubCreateFactory{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{}`, "")

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "empty")
		assert.Zero(t, stub.calls)
	})

	t.Run("MapsStorageNotReady", func(t *testing.T) {
		stub := &stubCreateFactory{newErr: fmt.Errorf("preflight: %w", app.ErrStorageNotReady)}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Storage_Not_Ready, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), app.ErrStorageNotReady.Error())
		assert.Equal(t, "rid-1", resp.GetRequestId())
	})

	t.Run("MapsRequestBuildErrorToFail", func(t *testing.T) {
		stub := &stubCreateFactory{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","strategy":"bogus"}`, "")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "build strategy")
		assert.Zero(t, stub.calls)
	})

	t.Run("SyncMapsFailStateToFail", func(t *testing.T) {
		stub := &stubCreateFactory{job: stubBackupJob{status: jobstate.BackupStatus{
			State:        jobstate.BackupStateFail,
			ErrorMessage: "bucket unavailable",
		}}}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "bucket unavailable")
		assert.Equal(t, "rid-1", resp.GetRequestId())
		assert.Equal(t, 1, stub.calls)
	})

	t.Run("AsyncRunsTheJobInTheBackground", func(t *testing.T) {
		stub := &stubCreateFactory{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","async":true}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "create backup is executing asynchronously", resp.GetMsg())
		assert.Equal(t, "rid-1", resp.GetRequestId())
		assert.Equal(t, "rid-1", stub.req.TaskID)
		assert.True(t, stub.job.ran)
	})

	t.Run("BackupRootPathForksConfig", func(t *testing.T) {
		// The v1 backup_root_path field is applied as a config override, not
		// sent through the request.
		stub := &stubCreateFactory{}
		s := newLoadedTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","backup_root_path":"other"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		require.NotNil(t, stub.params)
		assert.Equal(t, "other", stub.params.Backup.Storage.RootPath.Val)
		// The fork, not the server's own config, reaches the job.
		assert.NotSame(t, s.params, stub.params)
		// The server's own config stays on the default root path.
		assert.Equal(t, "backup", s.params.Backup.Storage.RootPath.Val)
	})
}

func TestToCreateBackupRequest(t *testing.T) {
	t.Run("MapsOptionFields", func(t *testing.T) {
		s := &Server{params: cfg.New()}

		req, err := s.toCreateBackupRequest(&apiv1.CreateBackupRequest{
			BackupName:           "backup1",
			RequestId:            "rid-1",
			Rbac:                 true,
			WithIndexExtra:       true,
			GcPauseEnable:        true,
			GcPauseAddress:       "http://manage",
			Strategy:             "skip_flush",
			Format:               "binlog",
			DropSnapshotIfExists: true,
		})

		require.NoError(t, err)
		assert.Equal(t, "rid-1", req.TaskID)
		assert.Equal(t, "backup1", req.Option.BackupName)
		assert.Equal(t, backup.StrategySkipFlush, req.Option.Strategy)
		assert.Equal(t, backup.FormatBinlog, req.Option.Format)
		assert.True(t, req.Option.BackupRBAC)
		assert.True(t, req.Option.BackupIndexExtra)
		assert.True(t, req.Option.PauseGC)
		assert.True(t, req.Option.DropSnapshotIfExists)
		assert.Equal(t, "http://manage", req.Option.ManageAddr)
	})
}

func TestToStrategy(t *testing.T) {
	// The deprecated fields are wire vocabulary, so these requests arrive as
	// JSON bodies, the way production sends them.
	tests := []struct {
		name string
		body string
		want backup.Strategy
	}{
		{
			name: "DeprecatedForceMapsToSkipFlush",
			body: `{"force":true}`,
			want: backup.StrategySkipFlush,
		},
		{
			name: "DeprecatedMetaOnlyMapsToMetaOnly",
			body: `{"meta_only":true}`,
			want: backup.StrategyMetaOnly,
		},
		{
			name: "ExplicitStrategyWinsOverDeprecatedFields",
			body: `{"strategy":"meta_only","force":true}`,
			want: backup.StrategyMetaOnly,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var req apiv1.CreateBackupRequest
			require.NoError(t, json.Unmarshal([]byte(tc.body), &req))
			got, err := toStrategy(&req)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCreateBackupToFilter(t *testing.T) {
	t.Run("FromFilter", func(t *testing.T) {
		f, err := toFilter(&apiv1.CreateBackupRequest{Filter: map[string]apiv1.CollFilter{
			"db1": {Colls: []string{"*"}},
			"db2": {Colls: []string{"coll1", "coll2"}},
		}})
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"db1": {AllowAll: true},
			"db2": {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
		}, f.DBCollFilter)
	})

	t.Run("FromDBCollections", func(t *testing.T) {
		// The object wire shape, bound the way the endpoint binds it.
		var request apiv1.CreateBackupRequest
		require.NoError(t, json.Unmarshal(
			[]byte(`{"db_collections":{"db1":["coll1","coll2"],"db2":["coll3","coll4"],"db3":[]}}`), &request))
		f, err := toFilter(&request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"db1": {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
			"db2": {CollName: map[string]struct{}{"coll3": {}, "coll4": {}}},
			"db3": {AllowAll: true},
		}, f.DBCollFilter)
	})

	t.Run("FromCollectionNames", func(t *testing.T) {
		var request apiv1.CreateBackupRequest
		require.NoError(t, json.Unmarshal([]byte(`{"collection_names":["coll1","db2.coll2"]}`), &request))
		f, err := toFilter(&request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"default": {CollName: map[string]struct{}{"coll1": {}}},
			"db2":     {CollName: map[string]struct{}{"coll2": {}}},
		}, f.DBCollFilter)
	})

	t.Run("EmptyRequestFiltersNothing", func(t *testing.T) {
		f, err := toFilter(&apiv1.CreateBackupRequest{})
		require.NoError(t, err)
		assert.Nil(t, f.DBCollFilter)
	})
}

// The deprecated db_collections field has always accepted two wire shapes: a
// JSON string holding the JSON object, or the object itself. Both must keep
// building the same filter through the real bind path.
func TestCreateBackupDbCollectionsWireForms(t *testing.T) {
	for name, body := range map[string]string{
		"StringForm": `{"backup_name":"backup1","db_collections":"{\"db1\":[],\"db2\":[\"c1\"]}"}`,
		"ObjectForm": `{"backup_name":"backup1","db_collections":{"db1":[],"db2":["c1"]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			stub := &stubCreateFactory{}
			s := newTestServer(t, withCreateBackup(stub))

			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/create", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			s.engine.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			assert.Equal(t, map[string]filter.CollFilter{
				"db1": {AllowAll: true},
				"db2": {CollName: map[string]struct{}{"c1": {}}},
			}, stub.req.Option.Filter.DBCollFilter)
		})
	}
}
