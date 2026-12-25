package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestHasL0HTTP(t *testing.T) {
	root := t.TempDir()
	params, err := cfg.Load("", map[string]string{
		"backup.storage.provider": cfg.ProviderLocal,
		"backup.storage.rootPath": root,
	})
	require.NoError(t, err)
	s, err := New(params, func(c *config) { c.taskMgr = task.NewManager() })
	require.NoError(t, err)
	silenceEngine(s)

	cli, err := storage.NewClient(context.Background(), storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	backupName := "res_job-020c06e1ea1e7dfzh5b2fb"
	backupDir := mpath.BackupDir(root, backupName)
	info := &backuppb.BackupInfo{Name: "src", CollectionBackups: []*backuppb.CollectionBackupInfo{{
		PartitionBackups: []*backuppb.PartitionBackupInfo{{
			SegmentBackups: []*backuppb.SegmentBackupInfo{{SegmentId: 200}},
		}},
	}}}
	query := "/api/v1/has_l0?backup_name=" + backupName + "&path=" + url.QueryEscape(root)

	for _, tc := range []struct {
		name  string
		setL0 func()
		want  bool
	}{
		{name: "NoL0", want: false},
		{name: "CollectionL0", setL0: func() {
			info.CollectionBackups[0].L0Segments = []*backuppb.SegmentBackupInfo{{SegmentId: 100}}
		}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.setL0 != nil {
				tc.setL0()
			}
			require.NoError(t, meta.Write(context.Background(), cli, backupDir, info))
			w := httptest.NewRecorder()
			s.engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, query, nil))
			require.Equal(t, http.StatusOK, w.Code)
			var response struct {
				Code backuppb.ResponseCode `json:"code"`
				Msg  string                `json:"msg"`
				Data hasL0Response         `json:"data"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			assert.Equal(t, backuppb.ResponseCode_Success, response.Code)
			assert.Equal(t, "success", response.Msg)
			assert.Equal(t, backupName, response.Data.BackupName)
			assert.Equal(t, tc.want, response.Data.HasL0)
		})
	}

	for _, tc := range []struct {
		query string
		code  backuppb.ResponseCode
	}{
		{query: "/api/v1/has_l0?backup_name=src", code: backuppb.ResponseCode_Parameter_Error},
		{query: "/api/v1/has_l0?backup_name=missing&path=" + url.QueryEscape(root), code: backuppb.ResponseCode_Fail},
	} {
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.query, nil))
		assert.Equal(t, http.StatusOK, w.Code)
		var response l0APIResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		assert.Equal(t, tc.code, response.Code)
		assert.NotEmpty(t, response.Msg)
	}
}

func TestL0CompactHTTPValidation(t *testing.T) {
	s := newTestServer(t, func(c *config) { c.taskMgr = task.NewManager() })
	for _, body := range []string{
		`{}`,
		`{"backup_name":"src","output_name":"src","path":"restore/job"}`,
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/l0compact", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		s.engine.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code)
		var response l0APIResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		assert.Equal(t, backuppb.ResponseCode_Parameter_Error, response.Code)
		assert.NotEmpty(t, response.Msg)
	}
}

func TestL0CompactHTTPReturnsExistingJobAndChecksSource(t *testing.T) {
	req := l0CompactRequest{
		BackupName: "res_job-020c06e1ea1e7dfzh5b2fb",
		OutputName: "l0c-020c06e1ea1e7dfzh5b2fb",
		Path:       "restore/job",
		BucketName: "bucket",
	}
	mgr := task.NewManager()
	gate := make(chan struct{})
	defer close(gate)

	tree, err := task.NewTree(task.LeafFunc(req.OutputName, func(context.Context) error {
		<-gate
		return nil
	}).WithLabels(task.Labels{app.L0CompactSourceLabel: req.BackupName}))
	require.NoError(t, err)
	require.NoError(t, mgr.Submit(l0CompactTaskID(req.BucketName, req.Path, req.OutputName), tree))

	s := newTestServer(t, func(c *config) { c.taskMgr = mgr })

	for _, method := range []string{http.MethodPost, http.MethodGet} {
		t.Run("MatchingSource_"+method, func(t *testing.T) {
			w := httptest.NewRecorder()
			var request *http.Request
			if method == http.MethodPost {
				body, err := json.Marshal(req)
				require.NoError(t, err)
				request = httptest.NewRequest(method, "/api/v1/l0compact", bytes.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
			} else {
				request = httptest.NewRequest(method,
					"/api/v1/get_l0compact?backup_name=res_job-020c06e1ea1e7dfzh5b2fb&output_name=l0c-020c06e1ea1e7dfzh5b2fb&path=restore/job&bucket_name=bucket", nil)
			}
			s.engine.ServeHTTP(w, request)
			assert.Equal(t, http.StatusOK, w.Code)
			var response struct {
				Code backuppb.ResponseCode `json:"code"`
				Msg  string                `json:"msg"`
				Data l0CompactResponse     `json:"data"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			assert.Equal(t, backuppb.ResponseCode_Success, response.Code)
			assert.Equal(t, "success", response.Msg)
			assert.Equal(t, l0CompactExecuting, response.Data.StateCode)
			assert.Equal(t, req.OutputName, response.Data.OutputName)
		})

		t.Run("DifferentSourceRejected_"+method, func(t *testing.T) {
			other := req
			other.BackupName = "other_backup"
			w := httptest.NewRecorder()
			var request *http.Request
			if method == http.MethodPost {
				body, err := json.Marshal(other)
				require.NoError(t, err)
				request = httptest.NewRequest(method, "/api/v1/l0compact", bytes.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
			} else {
				request = httptest.NewRequest(method,
					"/api/v1/get_l0compact?backup_name=other_backup&output_name=l0c-020c06e1ea1e7dfzh5b2fb&path=restore/job&bucket_name=bucket", nil)
			}
			s.engine.ServeHTTP(w, request)
			assert.Equal(t, http.StatusOK, w.Code)
			var response l0APIResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			assert.Equal(t, backuppb.ResponseCode_Parameter_Error, response.Code)
			assert.Contains(t, response.Msg, "different source backup")
		})
	}
}

func TestL0CompactHTTPStartAndFailureState(t *testing.T) {
	req := l0CompactRequest{
		BackupName: "src",
		OutputName: "dst",
		Path:       "restore/job",
		BucketName: "bucket",
	}
	runErr := errors.New("storage timeout")
	mgr := task.NewManager()
	s := newLoadedTestServer(t, func(c *config) {
		c.taskMgr = mgr
		c.l0CompactOutputExists = func(context.Context, *cfg.Config, string) (bool, error) {
			return false, nil
		}
		c.startL0Compact = func(_ context.Context, _ *cfg.Config, m *task.Manager, r app.L0CompactRequest) error {
			tree, err := task.NewTree(task.LeafFunc(r.OutputName, func(context.Context) error {
				return runErr
			}).WithLabels(task.Labels{app.L0CompactSourceLabel: r.BackupName}))
			if err != nil {
				return err
			}
			return m.Submit(r.TaskID, tree)
		}
	})

	body, err := json.Marshal(req)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, "/api/v1/l0compact", bytes.NewReader(body))
	httpReq.Header.Set("Content-Type", "application/json")
	s.engine.ServeHTTP(w, httpReq)
	require.Equal(t, http.StatusOK, w.Code)

	_, err = mgr.Wait(context.Background(), l0CompactTaskID(req.BucketName, req.Path, req.OutputName))
	require.NoError(t, err)

	w = httptest.NewRecorder()
	getReq := httptest.NewRequest(http.MethodGet,
		"/api/v1/get_l0compact?backup_name=src&output_name=dst&path=restore/job&bucket_name=bucket", nil)
	s.engine.ServeHTTP(w, getReq)
	require.Equal(t, http.StatusOK, w.Code)

	var response struct {
		Code backuppb.ResponseCode `json:"code"`
		Msg  string                `json:"msg"`
		Data l0CompactResponse     `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Equal(t, backuppb.ResponseCode_Success, response.Code)
	assert.Equal(t, l0CompactFailed, response.Data.StateCode)
	assert.Equal(t, runErr.Error(), response.Data.ErrorMessage)
}
