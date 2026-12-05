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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/core/restore"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func TestValidateRestoreRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     *apiv1.RestoreBackupRequest
		wantErr bool
	}{
		{
			name: "Valid",
			req:  &apiv1.RestoreBackupRequest{BackupName: "backup"},
		},
		{
			name:    "BackupNameEmpty",
			req:     &apiv1.RestoreBackupRequest{},
			wantErr: true,
		},
		{
			name:    "DropAndNotCreate",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", DropExistCollection: true, SkipCreateCollection: true},
			wantErr: true,
		},
		{
			name:    "RestorePlanAndCollectionSuffix",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", RestorePlan: &apiv1.RestorePlan{}, CollectionSuffix: "_suffix"},
			wantErr: true,
		},
		{
			name:    "RestorePlanAndCollectionRenames",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", RestorePlan: &apiv1.RestorePlan{}, CollectionRenames: map[string]string{"db1.coll1": "db2.coll2"}},
			wantErr: true,
		},
		{
			name:    "InvalidCollectionSuffix",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", CollectionSuffix: "invalid-suffix"},
			wantErr: true,
		},
		{
			name:    "InvalidStrategy",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", Strategy: "invalid"},
			wantErr: true,
		},
		{
			name: "ValidStrategy",
			req:  &apiv1.RestoreBackupRequest{BackupName: "backup", Strategy: "merged_seg"},
		},
		{
			name: "ValidSecondaries",
			req: &apiv1.RestoreBackupRequest{BackupName: "backup", Secondaries: []apiv1.Secondary{
				{Address: "http://10.0.0.2:19530", Token: "user:password"},
				{Address: "http://10.0.0.3:19530"},
			}},
		},
		{
			name:    "InvalidSecondary",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", Secondaries: []apiv1.Secondary{{Address: "10.0.0.2:19530"}}},
			wantErr: true,
		},
		{
			name: "ValidSnapshotSource",
			req:  &apiv1.RestoreBackupRequest{BackupName: "backup", SnapshotSource: "own_bucket"},
		},
		{
			name:    "InvalidSnapshotSource",
			req:     &apiv1.RestoreBackupRequest{BackupName: "backup", SnapshotSource: "relative"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRestoreRequest(tc.req)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// The deprecated use_v2_restore bool survives as a fallback for old callers:
// true maps to merged_seg, and an explicit strategy wins over it. The bool
// arrives inside the request's JSON body in production, so the tests set it
// the same way, which also keeps the deprecated field's name out of this code.
func TestToRestoreStrategy(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		want    restore.Strategy
		wantErr bool
	}{
		{
			name: "ExplicitStrategyWins",
			body: `{"strategy": "per_seg", "useV2Restore": true}`,
			want: restore.StrategyPerSeg,
		},
		{
			name: "ExplicitAutoWinsOverDeprecatedBool",
			body: `{"strategy": "auto", "useV2Restore": true}`,
			want: restore.StrategyAuto,
		},
		{
			name: "DeprecatedBoolMapsToMergedSeg",
			body: `{"useV2Restore": true}`,
			want: restore.StrategyMergedSeg,
		},
		{
			name: "NeitherSetIsAuto",
			body: `{}`,
			want: restore.StrategyAuto,
		},
		{
			name:    "InvalidStrategy",
			body:    `{"strategy": "invalid"}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var request apiv1.RestoreBackupRequest
			require.NoError(t, json.Unmarshal([]byte(tc.body), &request))
			strategy, err := toRestoreStrategy(&request)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, strategy)
		})
	}
}

func TestNewTableMapperFromCollRename(t *testing.T) {
	r, err := newTableMapperFromCollRename(map[string]string{
		"db1.*":     "db2.*",
		"db1.coll1": "db2.coll2",
		"coll1":     "coll2",
		"db1.":      "db2.",
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"db1": "db2"}, r.DBWildcard)
	assert.Equal(t, map[string][]collref.Name{
		"db1.coll1": {
			collref.New("db2", "coll2"),
		},
		"default.coll1": {
			collref.New("", "coll2"),
		},
	}, r.NameMapping)
}

func TestNewCollMapperFromPlan(t *testing.T) {
	plan := &apiv1.RestorePlan{Mapping: []*apiv1.RestoreMapping{
		{
			Source: "db1",
			Target: "db2",
			Colls: []*apiv1.RestoreCollectionMapping{
				{Source: "coll1", Target: "coll2"},
				{Source: "coll2", Target: "coll3"},
			},
		},
		{
			Source: "db1",
			Target: "db3",
			Colls: []*apiv1.RestoreCollectionMapping{
				{Source: "coll1", Target: "coll2"},
				{Source: "coll2", Target: "coll3"},
			},
		},
	}}

	mapper, err := newCollMapperFromPlan(plan)
	require.NoError(t, err)
	tMapper, ok := mapper.(*restore.TableMapper)
	require.True(t, ok)
	assert.Equal(t, map[string][]collref.Name{
		"db1.coll1": {
			collref.New("db2", "coll2"),
			collref.New("db3", "coll2"),
		},
		"db1.coll2": {
			collref.New("db2", "coll3"),
			collref.New("db3", "coll3"),
		},
	}, tMapper.NameMapping)
}

func TestNewCollMapper(t *testing.T) {
	t.Run("FromPlan", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{RestorePlan: &apiv1.RestorePlan{
			Mapping: []*apiv1.RestoreMapping{
				{
					Source: "db1",
					Target: "db2",
					Colls: []*apiv1.RestoreCollectionMapping{
						{Source: "coll1", Target: "coll2"},
					},
				},
			},
		}}
		mapper, err := newCollMapper(request)
		require.NoError(t, err)
		target := mapper.TargetNames(collref.New("db1", "coll1"))
		assert.ElementsMatch(t, []collref.Name{collref.New("db2", "coll2")}, target)
	})

	t.Run("FromCollRename", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{CollectionRenames: map[string]string{
			"db1.coll1": "db2.coll2",
		}}
		mapper, err := newCollMapper(request)
		require.NoError(t, err)
		target := mapper.TargetNames(collref.New("db1", "coll1"))
		assert.ElementsMatch(t, []collref.Name{collref.New("db2", "coll2")}, target)
	})

	t.Run("FromCollSuffix", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{CollectionSuffix: "_suffix"}
		mapper, err := newCollMapper(request)
		require.NoError(t, err)
		target := mapper.TargetNames(collref.New("db1", "coll1"))
		assert.ElementsMatch(t, []collref.Name{collref.New("db1", "coll1_suffix")}, target)
	})
}

func TestNewDBMapper(t *testing.T) {
	t.Run("FromPlan", func(t *testing.T) {
		plan := &apiv1.RestorePlan{Mapping: []*apiv1.RestoreMapping{{
			Source: "db1",
			Target: "db2",
		}, {
			Source: "db1",
			Target: "db3",
		}}}

		mapper, err := newDBMapper(plan)
		require.NoError(t, err)
		assert.Equal(t, map[string][]restore.DBMapping{
			"db1": {
				{Target: "db2"},
				{Target: "db3"},
			},
		}, mapper)
	})

	t.Run("Empty", func(t *testing.T) {
		plan := &apiv1.RestorePlan{}
		mapper, err := newDBMapper(plan)
		require.NoError(t, err)
		assert.Empty(t, mapper)
	})
}

func TestNewBackupFilter(t *testing.T) {
	t.Run("FromDBCollections", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{
			// CollectionNames will be ignored
			CollectionNames: []string{"coll1", "db2.coll2"},
			DbCollections:   apiv1.JSON(`{"db1":[],"db2":["coll1","coll2"], "": ["coll3"]}`),
		}
		f, err := newBackupFilter(request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"db1":     {AllowAll: true},
			"db2":     {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
			"default": {CollName: map[string]struct{}{"coll3": {}}},
		}, f.DBCollFilter)
	})

	t.Run("FromCollectionNames", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{CollectionNames: []string{"coll1", "db2.coll2"}}
		f, err := newBackupFilter(request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"default": {CollName: map[string]struct{}{"coll1": {}}},
			"db2":     {CollName: map[string]struct{}{"coll2": {}}},
		}, f.DBCollFilter)
	})

	t.Run("Empty", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{}
		f, err := newBackupFilter(request)
		require.NoError(t, err)
		assert.Empty(t, f.DBCollFilter)
	})
}

func TestNewTaskFilter(t *testing.T) {
	t.Run("FromPlan", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{
			// dbCollectionsAfterRename will be ignored
			DbCollectionsAfterRename: apiv1.JSON(`{"db1":[],"db2":["coll1","coll2"], "": ["coll3"]}`),
			RestorePlan: &apiv1.RestorePlan{
				Filter: map[string]apiv1.CollFilter{
					"db1": {Colls: []string{"coll1", "coll2"}},
					"db2": {Colls: []string{"coll3", "coll4"}},
				},
			}}
		f, err := newTaskFilter(request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"db1": {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
			"db2": {CollName: map[string]struct{}{"coll3": {}, "coll4": {}}},
		}, f.DBCollFilter)
	})

	t.Run("FromDBCollections", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{DbCollectionsAfterRename: apiv1.JSON(
			`{"db1":[],"db2":["coll1","coll2"], "": ["coll3"]}`)}
		f, err := newTaskFilter(request)
		require.NoError(t, err)
		assert.Equal(t, map[string]filter.CollFilter{
			"db1":     {AllowAll: true},
			"db2":     {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
			"default": {CollName: map[string]struct{}{"coll3": {}}},
		}, f.DBCollFilter)
	})

	t.Run("Empty", func(t *testing.T) {
		request := &apiv1.RestoreBackupRequest{}
		f, err := newTaskFilter(request)
		require.NoError(t, err)
		assert.Empty(t, f.DBCollFilter)
	})
}

func TestNewCollOverridesFromPlan(t *testing.T) {
	tests := []struct {
		name string
		plan *apiv1.RestorePlan
		want map[string]restore.CollOverride
	}{
		{
			name: "NilPlan",
			plan: nil,
			want: nil,
		},
		{
			name: "NoOverrides",
			plan: &apiv1.RestorePlan{
				Mapping: []*apiv1.RestoreMapping{{
					Source: "db1",
					Target: "db2",
					Colls:  []*apiv1.RestoreCollectionMapping{{Source: "coll1", Target: "coll2"}},
				}},
			},
			want: nil,
		},
		{
			name: "WithBothOverrides",
			plan: &apiv1.RestorePlan{
				Mapping: []*apiv1.RestoreMapping{{
					Source: "db1",
					Target: "db2",
					Colls: []*apiv1.RestoreCollectionMapping{
						{
							Source:   "coll1",
							Target:   "coll2",
							Override: &apiv1.RestoreCollectionOverride{ShardNum: 2, Description: "desc"},
						},
						{Source: "coll3", Target: "coll4"},
					},
				}},
			},
			want: map[string]restore.CollOverride{
				"db2.coll2": {ShardNum: 2, Description: "desc"},
			},
		},
		{
			name: "EmptyOverrideSkipped",
			plan: &apiv1.RestorePlan{
				Mapping: []*apiv1.RestoreMapping{{
					Source: "db1",
					Target: "db2",
					Colls: []*apiv1.RestoreCollectionMapping{{
						Source:   "coll1",
						Target:   "coll2",
						Override: &apiv1.RestoreCollectionOverride{},
					}},
				}},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, newCollOverridesFromPlan(tc.plan))
		})
	}
}

// stubRestoreJob stands in for *app.RestoreJob: a canned settlement and a
// call count, so tests can assert whether the handler ran the job at all.
type stubRestoreJob struct {
	status  jobstate.RestoreStatus
	waitErr error
	calls   int
}

func (j *stubRestoreJob) Run(context.Context) { j.calls++ }

func (j *stubRestoreJob) Wait(context.Context) (jobstate.RestoreStatus, error) {
	return j.status, j.waitErr
}

// stubRestoreFactory stands in for the job factory: the params and request it
// was called with, a canned construction error, and a call count so tests can
// assert whether the handler reached the action at all.
type stubRestoreFactory struct {
	params *cfg.Config
	req    app.RestoreRequest
	newErr error
	job    *stubRestoreJob
	calls  int
}

// withRestoreBackup wires the stub as the job factory. newErr simulates a
// construction failure — client build, meta read or registration — which
// happens before any job runs.
func withRestoreBackup(stub *stubRestoreFactory) Option {
	return func(c *config) {
		c.newRestoreJob = func(_ context.Context, params *cfg.Config, req app.RestoreRequest) (restoreJob, error) {
			stub.params = params
			stub.req = req
			stub.calls++
			if stub.newErr != nil {
				return nil, stub.newErr
			}
			if stub.job.status.ID == "" {
				stub.job.status.ID = req.TaskID
			}
			return stub.job, nil
		}
	}
}

// newStubRestoreStatus returns a job snapshot the rendering can run over.
func newStubRestoreStatus() jobstate.RestoreStatus {
	return jobstate.RestoreStatus{
		ID:        "task-1",
		State:     jobstate.RestoreStateSuccess,
		StartTime: time.Unix(1, 0),
		EndTime:   time.Unix(2, 0),
	}
}

func restoreBackup(t *testing.T, s *Server, body string) apiv1.RestoreBackupResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/restore", strings.NewReader(body))
	s.engine.ServeHTTP(w, req)

	var resp apiv1.RestoreBackupResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleRestoreBackup(t *testing.T) {
	t.Run("SyncRunsTheJob", func(t *testing.T) {
		job := &stubRestoreJob{status: newStubRestoreStatus()}
		stub := &stubRestoreFactory{job: job}
		s := newTestServer(t, withRestoreBackup(stub))

		resp := restoreBackup(t, s, `{"backup_name":"backup1"}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "success", resp.GetMsg())
		require.NotNil(t, resp.Data)
		assert.Equal(t, "task-1", resp.Data.Id)
		assert.Equal(t, 1, stub.calls)
		assert.False(t, stub.req.Option.EnableResume)
		assert.Equal(t, 1, job.calls)
		// No override fields: the config travels to the job untouched.
		assert.Same(t, s.params, stub.params)
	})

	t.Run("RejectsInvalidBody", func(t *testing.T) {
		stub := &stubRestoreFactory{}
		s := newTestServer(t, withRestoreBackup(stub))

		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/restore", strings.NewReader("{invalid"))
		s.engine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Zero(t, stub.calls)
	})

	t.Run("DefaultsRequestIdAndTaskId", func(t *testing.T) {
		job := &stubRestoreJob{}
		stub := &stubRestoreFactory{job: job}
		s := newTestServer(t, withRestoreBackup(stub))

		resp := restoreBackup(t, s, `{"backup_name":"backup1"}`)

		// The response echoes a generated request id; the factory got a
		// generated task id of the endpoint's own "restore_" shape.
		assert.NotEmpty(t, resp.GetRequestId())
		assert.True(t, strings.HasPrefix(stub.req.TaskID, "restore_"))
		assert.Equal(t, "backup1", stub.req.BackupName)
	})

	t.Run("SecondariesReachTheOption", func(t *testing.T) {
		job := &stubRestoreJob{}
		stub := &stubRestoreFactory{job: job}
		s := newTestServer(t, withRestoreBackup(stub))

		resp := restoreBackup(t, s, `{"backup_name":"backup1","secondaries":[{"address":"http://10.0.0.2:19530","token":"user:password"},{"address":"http://10.0.0.3:19530","token":"raw-api-token"}]}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, []restore.Secondary{
			{Address: "http://10.0.0.2:19530", Token: "user:password"},
			{Address: "http://10.0.0.3:19530", Token: "raw-api-token"},
		}, stub.req.Option.Secondaries)
	})

	t.Run("RejectsLegacyStringSecondaries", func(t *testing.T) {
		stub := &stubRestoreFactory{}
		s := newTestServer(t, withRestoreBackup(stub))

		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/restore", strings.NewReader(
			`{"backup_name":"backup1","secondaries":["http://10.0.0.2:19530"]}`))
		s.engine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Zero(t, stub.calls)
	})

	for _, tc := range []struct {
		name   string
		body   string
		verify func(t *testing.T, serverParams, jobParams *cfg.Config)
	}{
		{
			name: "BucketNameForksConfig",
			body: `{"backup_name":"backup1","bucket_name":"other-bucket"}`,
			verify: func(t *testing.T, serverParams, jobParams *cfg.Config) {
				assert.Equal(t, "other-bucket", jobParams.Backup.Storage.BucketName.Val)
				assert.NotEqual(t, "other-bucket", serverParams.Backup.Storage.BucketName.Val)
			},
		},
		{
			name: "PathForksConfig",
			body: `{"backup_name":"backup1","path":"other"}`,
			verify: func(t *testing.T, serverParams, jobParams *cfg.Config) {
				assert.Equal(t, "other", jobParams.Backup.Storage.RootPath.Val)
				assert.Equal(t, "backup", serverParams.Backup.Storage.RootPath.Val)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubRestoreFactory{job: &stubRestoreJob{}}
			s := newLoadedTestServer(t, withRestoreBackup(stub))

			resp := restoreBackup(t, s, tc.body)

			assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
			require.NotNil(t, stub.params)
			assert.NotSame(t, s.params, stub.params)
			tc.verify(t, s.params, stub.params)
		})
	}

	for _, tc := range []struct {
		name          string
		body          string
		newErr        error
		waitErr       error
		getRestoreErr error
		wantCode      backuppb.ResponseCode
		wantMsg       string
	}{
		{
			name:     "MapsUnknownBackupToParameterError",
			body:     `{"backup_name":"backup1"}`,
			newErr:   fmt.Errorf("app: backup backup1: %w", app.ErrBackupNotFound),
			wantCode: backuppb.ResponseCode_Parameter_Error,
			wantMsg:  "backup backup1: backup not found",
		},
		{
			name:     "RejectsDuplicateTargetBeforeAsyncAcceptance",
			body:     `{"backup_name":"backup1","async":true}`,
			newErr:   fmt.Errorf("%w db.x", restore.ErrDuplicateTarget),
			wantCode: backuppb.ResponseCode_Parameter_Error,
			wantMsg:  "duplicate target collection db.x",
		},
		{
			name:     "MapsJobBuildErrorToFail",
			body:     `{"backup_name":"backup1"}`,
			newErr:   errors.New("dial timeout"),
			wantCode: backuppb.ResponseCode_Fail,
			wantMsg:  "dial timeout",
		},
		{
			name:     "MapsWaitErrorToFail",
			body:     `{"backup_name":"backup1"}`,
			waitErr:  errors.New("context deadline exceeded"),
			wantCode: backuppb.ResponseCode_Fail,
			wantMsg:  "context deadline exceeded",
		},
		{
			name:          "AsyncMapsGetRestoreErrorToFail",
			body:          `{"backup_name":"backup1","async":true}`,
			getRestoreErr: errors.New("task mgr closed"),
			wantCode:      backuppb.ResponseCode_Fail,
			wantMsg:       "task mgr closed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubRestoreFactory{newErr: tc.newErr, job: &stubRestoreJob{waitErr: tc.waitErr}}
			opts := []Option{withRestoreBackup(stub)}
			if tc.getRestoreErr != nil {
				opts = append(opts, withGetRestore(&stubGetRestore{executeErr: tc.getRestoreErr}, nil))
			}
			s := newTestServer(t, opts...)

			resp := restoreBackup(t, s, tc.body)

			assert.Equal(t, tc.wantCode, resp.GetCode())
			assert.Contains(t, resp.GetMsg(), tc.wantMsg)
			assert.Nil(t, resp.Data)
			assert.Equal(t, 1, stub.calls)
		})
	}

	t.Run("MapsFailedStatusToFail", func(t *testing.T) {
		job := &stubRestoreJob{status: jobstate.RestoreStatus{
			State:        jobstate.RestoreStateFail,
			ErrorMessage: "bulk insert failed",
			EnableResume: true,
		}}
		stub := &stubRestoreFactory{job: job}
		s := newTestServer(t, withRestoreBackup(stub))

		resp := restoreBackup(t, s, `{"backup_name":"backup1","enableResume":true}`)

		assert.Equal(t, backuppb.ResponseCode_Fail, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "bulk insert failed")
		assert.True(t, stub.req.Option.EnableResume)
		require.NotNil(t, resp.Data)
		assert.NotEmpty(t, stub.req.TaskID)
		assert.Equal(t, stub.req.TaskID, resp.Data.Id)
		assert.Equal(t, backuppb.RestoreTaskStateCode_FAIL, resp.Data.StateCode)
		assert.True(t, resp.Data.EnableResume)
		assert.Equal(t, 1, job.calls)
	})

	t.Run("AsyncRunsTheJobAndReportsIt", func(t *testing.T) {
		job := &stubRestoreJob{}
		stub := &stubRestoreFactory{job: job}
		s := newTestServer(t, withRestoreBackup(stub), withGetRestore(&stubGetRestore{status: newStubRestoreStatus()}, nil))

		resp := restoreBackup(t, s, `{"backup_name":"backup1","async":true}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "restore backup is executing asynchronously", resp.GetMsg())
		require.NotNil(t, resp.Data)
		assert.Equal(t, "task-1", resp.Data.Id)
		assert.Equal(t, 1, job.calls)
	})
}

// stubRestoreSecondaryFactory stands in for the secondary job factory: the
// params and request it was called with, a canned construction error, and a
// call count.
type stubRestoreSecondaryFactory struct {
	params *cfg.Config
	req    app.RestoreSecondaryRequest
	newErr error
	job    *stubRestoreJob
	calls  int
}

// withRestoreSecondary wires the stub as the secondary job factory. newErr
// simulates a construction failure, which happens before any job runs.
func withRestoreSecondary(stub *stubRestoreSecondaryFactory) Option {
	return func(c *config) {
		c.newRestoreSecondaryJob = func(_ context.Context, params *cfg.Config, req app.RestoreSecondaryRequest) (restoreJob, error) {
			stub.params = params
			stub.req = req
			stub.calls++
			if stub.newErr != nil {
				return nil, stub.newErr
			}
			return stub.job, nil
		}
	}
}

func restoreSecondary(t *testing.T, s *Server, body string) apiv1.RestoreBackupResponse {
	t.Helper()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/restore_secondary", strings.NewReader(body))
	s.engine.ServeHTTP(w, req)

	var resp apiv1.RestoreBackupResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	return resp
}

func TestHandleRestoreSecondary(t *testing.T) {
	t.Run("SyncRunsTheJob", func(t *testing.T) {
		job := &stubRestoreJob{status: newStubRestoreStatus()}
		stub := &stubRestoreSecondaryFactory{job: job}
		s := newTestServer(t, withRestoreSecondary(stub))

		resp := restoreSecondary(t, s, `{"backup_name":"backup1","sourceClusterID":"src","targetClusterID":"dst"}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "success", resp.GetMsg())
		require.NotNil(t, resp.Data)
		assert.Equal(t, "task-1", resp.Data.Id)
		assert.Equal(t, 1, stub.calls)
		assert.Equal(t, 1, job.calls)
		// The request id doubles as the restore task id.
		assert.NotEmpty(t, resp.GetRequestId())
		assert.Equal(t, resp.GetRequestId(), stub.req.TaskID)
		assert.False(t, stub.req.EnableResume)
		assert.Same(t, s.params, stub.params)
	})

	t.Run("RejectsMissingClusterIDsWithoutBuildingAJob", func(t *testing.T) {
		stub := &stubRestoreSecondaryFactory{}
		s := newTestServer(t, withRestoreSecondary(stub))

		resp := restoreSecondary(t, s, `{"backup_name":"backup1"}`)

		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, resp.GetCode())
		assert.Contains(t, resp.GetMsg(), "source cluster id is required")
		assert.Zero(t, stub.calls)
	})

	t.Run("PathForksConfig", func(t *testing.T) {
		// The v1 path field is applied as a config override, not sent
		// through the request.
		stub := &stubRestoreSecondaryFactory{job: &stubRestoreJob{}}
		s := newLoadedTestServer(t, withRestoreSecondary(stub))

		resp := restoreSecondary(t, s, `{"backup_name":"backup1","sourceClusterID":"src","targetClusterID":"dst","path":"other"}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		require.NotNil(t, stub.params)
		assert.Equal(t, "other", stub.params.Backup.Storage.RootPath.Val)
		// The fork, not the server's own config, reaches the job.
		assert.NotSame(t, s.params, stub.params)
		// The server's own config stays on the default root path.
		assert.Equal(t, "backup", s.params.Backup.Storage.RootPath.Val)
	})

	for _, tc := range []struct {
		name     string
		newErr   error
		status   jobstate.RestoreStatus
		wantCode backuppb.ResponseCode
		wantMsg  string
	}{
		{
			name:     "MapsUnknownBackupToParameterError",
			newErr:   fmt.Errorf("app: backup backup1: %w", app.ErrBackupNotFound),
			wantCode: backuppb.ResponseCode_Parameter_Error,
			wantMsg:  "backup backup1: backup not found",
		},
		{
			name:     "MapsJobBuildErrorToFail",
			newErr:   errors.New("dial timeout"),
			wantCode: backuppb.ResponseCode_Fail,
			wantMsg:  "dial timeout",
		},
		{
			name: "MapsFailedStatusToFail",
			status: jobstate.RestoreStatus{
				State:        jobstate.RestoreStateFail,
				ErrorMessage: "ddl replay failed",
			},
			wantCode: backuppb.ResponseCode_Fail,
			wantMsg:  "ddl replay failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubRestoreSecondaryFactory{
				newErr: tc.newErr,
				job:    &stubRestoreJob{status: tc.status},
			}
			s := newTestServer(t, withRestoreSecondary(stub))

			resp := restoreSecondary(t, s, `{"backup_name":"backup1","sourceClusterID":"src","targetClusterID":"dst"}`)

			assert.Equal(t, tc.wantCode, resp.GetCode())
			assert.Contains(t, resp.GetMsg(), tc.wantMsg)
			assert.Equal(t, 1, stub.calls)
		})
	}

	t.Run("AsyncRunsTheJobAndReportsIt", func(t *testing.T) {
		job := &stubRestoreJob{}
		stub := &stubRestoreSecondaryFactory{job: job}
		s := newTestServer(t, withRestoreSecondary(stub), withGetRestore(&stubGetRestore{status: newStubRestoreStatus()}, nil))

		resp := restoreSecondary(t, s, `{"backup_name":"backup1","sourceClusterID":"src","targetClusterID":"dst","async":true,"enableResume":true}`)

		assert.Equal(t, backuppb.ResponseCode_Success, resp.GetCode())
		assert.Equal(t, "restore backup is executing asynchronously", resp.GetMsg())
		assert.True(t, stub.req.EnableResume)
		assert.Equal(t, 1, job.calls)
	})
}

func TestRestoreRejectsInvalidTaskID(t *testing.T) {
	s := newListTestServer(t)
	for _, tc := range []struct{ name, path, body string }{
		{"Restore", "/api/v1/restore", `{"backup_name":"backup1","id":"team//job"}`},
		{"Secondary", "/api/v1/restore_secondary", `{"backup_name":"backup1","requestId":"team/job"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			s.engine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body)))
			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.Contains(t, w.Body.String(), "restore task ID")
		})
	}
}
