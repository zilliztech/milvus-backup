package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// stubCreateBackup stands in for app.StartCreateBackup over an isolated
// task.Manager: startErr simulates an admission failure, runErr is what the
// background task settles on, and gate (when non-nil) holds execution until
// closed so tests can assert async responses return before completion.
type stubCreateBackup struct {
	params   *cfg.Config
	req      app.CreateBackupRequest
	startErr error
	runErr   error
	gate     <-chan struct{}
	calls    int
}

func withCreateBackup(stub *stubCreateBackup) Option {
	return func(c *config) {
		c.taskMgr = task.NewManager()
		c.startCreateBackup = func(_ context.Context, params *cfg.Config, mgr *task.Manager, req app.CreateBackupRequest) error {
			stub.params = params
			stub.req = req
			stub.calls++
			if stub.startErr != nil {
				return stub.startErr
			}
			tree, err := task.NewTree(task.LeafFunc("backup", func(context.Context) error {
				if stub.gate != nil {
					<-stub.gate
				}
				return stub.runErr
			}).WithLabels(task.Labels{backup.LabelBackupName: req.Option.BackupName}))
			if err != nil {
				return err
			}
			return mgr.Submit(req.TaskID, tree, task.WithExclusiveKey("backup:"+req.Option.BackupName))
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
	t.Run("SyncRunsTheTask", func(t *testing.T) {
		stub := &stubCreateBackup{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "success", resp.GetMsg())
		assert.Equal(t, "backup1", stub.req.Option.BackupName)
		assert.Equal(t, "rid-1", stub.req.TaskID)
		assert.Equal(t, backup.StrategyAuto, stub.req.Option.Strategy)
		assert.Equal(t, 1, stub.calls)
		// No backup_root_path: the config travels to the action untouched.
		assert.Same(t, s.params, stub.params)

		snap, err := s.config.taskMgr.Snapshot("rid-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
	})

	t.Run("RejectsInvalidNameWithoutStartingATask", func(t *testing.T) {
		stub := &stubCreateBackup{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"bad name"}`, "")

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "whitespace")
		assert.Zero(t, stub.calls)
	})

	t.Run("RejectsEmptyNameWithoutStartingATask", func(t *testing.T) {
		stub := &stubCreateBackup{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{}`, "")

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "empty")
		assert.Zero(t, stub.calls)
	})

	t.Run("MapsStorageNotReady", func(t *testing.T) {
		stub := &stubCreateBackup{startErr: fmt.Errorf("preflight: %w", app.ErrStorageNotReady)}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Storage_Not_Ready, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), app.ErrStorageNotReady.Error())
		assert.Equal(t, "rid-1", resp.GetRequestId())
	})

	t.Run("MapsRequestBuildErrorToFail", func(t *testing.T) {
		stub := &stubCreateBackup{}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","strategy":"bogus"}`, "")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "build strategy")
		assert.Zero(t, stub.calls)
	})

	t.Run("SyncMapsFailStateToFail", func(t *testing.T) {
		stub := &stubCreateBackup{runErr: errors.New("bucket unavailable")}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "bucket unavailable")
		assert.Equal(t, "rid-1", resp.GetRequestId())
		assert.Equal(t, 1, stub.calls)
	})

	t.Run("AsyncReturnsBeforeTaskSettles", func(t *testing.T) {
		gate := make(chan struct{})
		stub := &stubCreateBackup{gate: gate}
		s := newTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","async":true}`, "rid-1")
		close(gate)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "create backup is executing asynchronously", resp.GetMsg())
		assert.Equal(t, "rid-1", resp.GetRequestId())
		assert.Equal(t, "rid-1", stub.req.TaskID)

		snap, err := s.config.taskMgr.Wait(context.Background(), "rid-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
	})

	t.Run("BackupRootPathForksConfig", func(t *testing.T) {
		// The v1 backup_root_path field is applied as a config override, not
		// sent through the request.
		stub := &stubCreateBackup{}
		s := newLoadedTestServer(t, withCreateBackup(stub))

		resp := postBackup(t, s, `{"backup_name":"backup1","backup_root_path":"other"}`, "rid-1")

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		require.NotNil(t, stub.params)
		assert.Equal(t, "other", stub.params.Backup.Storage.RootPath.Val)
		// The fork, not the server's own config, reaches the action.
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
		want, err := filter.Parse("db1.*,db2.coll1,db2.coll2")
		require.NoError(t, err)
		assert.Equal(t, want, f)
	})

	t.Run("FromDBCollections", func(t *testing.T) {
		// The object wire shape, bound the way the endpoint binds it.
		var request apiv1.CreateBackupRequest
		require.NoError(t, json.Unmarshal(
			[]byte(`{"db_collections":{"db1":["coll1","coll2"],"db2":["coll3","coll4"],"db3":[]}}`), &request))
		f, err := toFilter(&request)
		require.NoError(t, err)
		want, err := filter.Parse("db1.coll1,db1.coll2,db2.coll3,db2.coll4,db3.*")
		require.NoError(t, err)
		assert.Equal(t, want, f)
	})

	t.Run("FromCollectionNames", func(t *testing.T) {
		var request apiv1.CreateBackupRequest
		require.NoError(t, json.Unmarshal([]byte(`{"collection_names":["coll1","db2.coll2"]}`), &request))
		f, err := toFilter(&request)
		require.NoError(t, err)
		want, err := filter.Parse("default.coll1,db2.coll2")
		require.NoError(t, err)
		assert.Equal(t, want, f)
	})

	t.Run("EmptyRequestFiltersNothing", func(t *testing.T) {
		f, err := toFilter(&apiv1.CreateBackupRequest{})
		require.NoError(t, err)
		assert.Equal(t, filter.Spec{}, f)
	})
}

// The deprecated db_collections field has always accepted two wire shapes: a
// JSON string holding the JSON object, or the object itself. Both must keep
// building the same filter through the real bind path.
func TestCreateBackupDbCollectionsWireForms(t *testing.T) {
	want, err := filter.Parse("db1.*,db2.c1")
	require.NoError(t, err)

	for name, body := range map[string]string{
		"StringForm": `{"backup_name":"backup1","db_collections":"{\"db1\":[],\"db2\":[\"c1\"]}"}`,
		"ObjectForm": `{"backup_name":"backup1","db_collections":{"db1":[],"db2":["c1"]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			stub := &stubCreateBackup{}
			s := newTestServer(t, withCreateBackup(stub))

			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/create", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			s.engine.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			assert.Equal(t, want, stub.req.Option.Filter)
		})
	}
}
