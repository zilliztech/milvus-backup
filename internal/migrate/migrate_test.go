package migrate

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// fakeStagingS3 serves path-style S3 PutObject and ListObjectsV2 requests in
// memory so Plan can run end-to-end through real storage.NewClient, Copier, and
// VerifyPrefixTask without private constructor hooks.
type fakeStagingS3 struct {
	url        string
	hideOnList bool
	listHits   atomic.Int32

	mu      sync.Mutex
	objects map[string][]byte
}

func newFakeStagingS3(t *testing.T, bucket string) *fakeStagingS3 {
	t.Helper()

	s := &fakeStagingS3{objects: make(map[string][]byte)}
	bucketPrefix := "/" + bucket + "/"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			key := strings.TrimPrefix(r.URL.Path, bucketPrefix)
			s.mu.Lock()
			s.objects[key] = body
			s.mu.Unlock()
			w.Header().Set("ETag", `"1"`)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			s.listHits.Add(1)
			type objectEntry struct {
				Key  string `xml:"Key"`
				Size int    `xml:"Size"`
			}
			type listBucketResult struct {
				XMLName     xml.Name      `xml:"ListBucketResult"`
				Name        string        `xml:"Name"`
				IsTruncated bool          `xml:"IsTruncated"`
				Contents    []objectEntry `xml:"Contents"`
			}
			res := listBucketResult{Name: bucket}
			if !s.hideOnList {
				prefix := r.URL.Query().Get("prefix")
				s.mu.Lock()
				for _, k := range slices.Sorted(maps.Keys(s.objects)) {
					if strings.HasPrefix(k, prefix) {
						res.Contents = append(res.Contents, objectEntry{Key: k, Size: len(s.objects[k])})
					}
				}
				s.mu.Unlock()
			}
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(res)

		default:
			http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	s.url = srv.URL
	return s
}

// fakeCloudServer serves the Zilliz Cloud volume-apply and remote-migrate HTTP
// endpoints in memory so Plan runs end-to-end through the real cloud HTTP client.
type fakeCloudServer struct {
	url        string
	resp       applyVolumeResp
	applyErr   string
	migrateErr string

	mu           sync.Mutex
	lastAuth     string
	applyCalls   int
	lastApply    applyVolumeReq
	migrateCalls int
	lastMigrate  migrateReq
}

func newFakeCloudServer(t *testing.T, s3URL, uploadPath string) *fakeCloudServer {
	t.Helper()

	s := &fakeCloudServer{
		resp: applyVolumeResp{
			Cloud:      cfg.ProviderAWS,
			Endpoint:   s3URL,
			Region:     "us-west-2",
			BucketName: "stage-bucket",
			UploadPath: uploadPath,
			VolumeName: "stage-vol-1",
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/volumes/apply":
			var req applyVolumeReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.lastAuth = r.Header.Get("Authorization")
			s.applyCalls++
			s.lastApply = req
			applyErr := s.applyErr
			out := s.resp
			s.mu.Unlock()

			if applyErr != "" {
				_ = json.NewEncoder(w).Encode(cloudResp[applyVolumeResp]{Code: 1, Message: applyErr})
				return
			}
			out.Credentials = credentials{
				ExpireTime:   time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
				SessionToken: "token-1",
				TmpAK:        "ak-1",
				TmpSK:        "sk-1",
			}
			_ = json.NewEncoder(w).Encode(cloudResp[applyVolumeResp]{Code: 0, Data: out})

		case "/v2/migrations/startByRemote":
			var req migrateReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.lastAuth = r.Header.Get("Authorization")
			s.migrateCalls++
			s.lastMigrate = req
			migrateErr := s.migrateErr
			s.mu.Unlock()

			if migrateErr != "" {
				_ = json.NewEncoder(w).Encode(cloudResp[migrateResp]{Code: 1, Message: migrateErr})
				return
			}
			_ = json.NewEncoder(w).Encode(cloudResp[migrateResp]{Code: 0, Data: migrateResp{JobID: "cloud-job-99"}})

		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	s.url = srv.URL
	return s
}

func writeTestBackupFiles(t *testing.T, files map[string][]byte) (string, int64) {
	t.Helper()

	srcRoot := filepath.Join(t.TempDir(), "src", "backup1") + string(os.PathSeparator)
	var totalBytes int64
	for rel, body := range files {
		full := filepath.Join(srcRoot, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, body, 0o644))
		totalBytes += int64(len(body))
	}
	return srcRoot, totalBytes
}

func TestMigratePlanExecution(t *testing.T) {
	t.Run("UploadsVerifiesAndTriggersCloudMigrate", func(t *testing.T) {
		localCli, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)

		files := map[string][]byte{
			"meta/full_meta.json":            []byte(`{"id":"1","name":"backup1"}`),
			"binlogs/insert_log/1/2/seg.bin": []byte("segment-insert-payload-bytes"),
			"binlogs/delta_log/1/2/l0.bin":   []byte("l0-delta-payload"),
		}
		srcRoot, expectedBytes := writeTestBackupFiles(t, files)
		s3Srv := newFakeStagingS3(t, "stage-bucket")
		cloudSrv := newFakeCloudServer(t, s3Srv.url, "volumes/stage-vol-1/task-42/")

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-42",
			BackupName:    "backup1",
			ClusterID:     "in01-cluster",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: localCli,
			BackupDir:     srcRoot,
			Concurrency:   2,
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		pre := tree.Snapshot()
		assert.Equal(t, "backup=backup1, cluster=in01-cluster", pre.Desc)
		require.Len(t, pre.Children, 4)
		assert.Equal(t, "apply-volume", pre.Children[0].Name)
		assert.Equal(t, task.RoleSetup, pre.Children[0].Role)
		assert.Empty(t, pre.Children[0].Desc)
		assert.Equal(t, "upload", pre.Children[1].Name)
		assert.Equal(t, task.RoleWork, pre.Children[1].Role)
		assert.Equal(t, "verify", pre.Children[2].Name)
		assert.Equal(t, task.RoleWork, pre.Children[2].Role)
		assert.Empty(t, pre.Children[2].Desc)
		assert.Equal(t, "start-migrate", pre.Children[3].Name)
		assert.Equal(t, task.RoleWork, pre.Children[3].Role)
		assert.Empty(t, pre.Children[3].Desc)

		require.NoError(t, tree.Run(t.Context()))

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.State)
		require.NotNil(t, snap.Meter)
		assert.Equal(t, task.UnitBytes, snap.Meter.Unit)
		assert.Equal(t, expectedBytes, snap.Meter.Done)
		assert.Equal(t, expectedBytes, snap.Meter.Total)
		assert.True(t, snap.Meter.TotalExact)

		for rel, want := range files {
			assert.Equal(t, want, s3Srv.objects["volumes/stage-vol-1/task-42/"+rel])
		}
		assert.Equal(t, "Bearer test-api-key", cloudSrv.lastAuth)
		assert.Equal(t, applyVolumeReq{ClusterID: "in01-cluster", Path: "task-42"}, cloudSrv.lastApply)
		assert.Equal(t, migrateReq{
			Source:      migrateSource{StageName: "stage-vol-1", DataPath: "task-42"},
			Destination: migrateDest{ClusterID: "in01-cluster"},
		}, cloudSrv.lastMigrate)

		jobID, err := cloudJobID.Reader().Get()
		require.NoError(t, err)
		assert.Equal(t, "cloud-job-99", jobID)
	})

	t.Run("SkipsDirectoryPlaceholdersFromObjectStorage", func(t *testing.T) {
		payload := []byte(`{"id":"1"}`)
		src := storagetest.NewMockClient(t)
		src.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderS3, Bucket: "src-bucket"}).Maybe()
		src.EXPECT().NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: "root/backup1/meta/", Length: 0},
				{Key: "root/backup1/meta/full_meta.json", Length: int64(len(payload))},
			})).Times(2)
		src.EXPECT().GetObject(mock.Anything, "root/backup1/meta/full_meta.json").
			Return(&storage.Object{Length: int64(len(payload)), Body: io.NopCloser(bytes.NewReader(payload))}, nil).Once()

		s3Srv := newFakeStagingS3(t, "stage-bucket")
		cloudSrv := newFakeCloudServer(t, s3Srv.url, "upload/task-dir/")
		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-dir",
			BackupName:    "backup1",
			ClusterID:     "in01-cluster",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: src,
			BackupDir:     "root/backup1/",
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)
		require.NoError(t, tree.Run(t.Context()))

		snap := tree.Snapshot()
		require.NotNil(t, snap.Meter)
		assert.EqualValues(t, len(payload), snap.Meter.Total)
		assert.Equal(t, map[string][]byte{"upload/task-dir/meta/full_meta.json": payload}, s3Srv.objects)
	})

	t.Run("ApplyFailureShortCircuitsDownstreamLeaves", func(t *testing.T) {
		cloudSrv := newFakeCloudServer(t, "", "")
		cloudSrv.applyErr = "invalid api key"
		cloudJobID := task.NewSlot[string]("cloud-job-id")
		src := storagetest.NewMockClient(t)
		src.EXPECT().Config().Return(storage.Config{}).Maybe()
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: src,
			BackupDir:     "root/backup1/",
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "invalid api key")
		assert.Zero(t, cloudSrv.migrateCalls)

		snap := tree.Snapshot()
		assert.Equal(t, task.StateFailed, snap.State)
		assert.Equal(t, task.StateFailed, snap.Children[0].State)
		assert.Equal(t, task.StatePending, snap.Children[1].State)
		assert.Equal(t, task.StatePending, snap.Children[2].State)
		assert.Equal(t, task.StatePending, snap.Children[3].State)
		_, err = cloudJobID.Reader().Get()
		assert.ErrorIs(t, err, task.ErrSlotUnset)
	})

	t.Run("CopyFailureSkipsVerifyAndStartMigrate", func(t *testing.T) {
		src := storagetest.NewMockClient(t)
		src.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderS3, Bucket: "src-bucket"}).Maybe()
		// Both scanExpected and CopyPrefix list the prefix; GetObject fails with the
		// unrecoverable ErrObjectNotFound so streamCopier aborts without retry backoff.
		src.EXPECT().NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: "root/backup1/meta/full_meta.json", Length: 12},
			})).Times(2)
		src.EXPECT().GetObject(mock.Anything, "root/backup1/meta/full_meta.json").
			Return(nil, storage.ErrObjectNotFound).Once()

		s3Srv := newFakeStagingS3(t, "stage-bucket")
		cloudSrv := newFakeCloudServer(t, s3Srv.url, "upload/task-1/")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: src,
			BackupDir:     "root/backup1/",
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "copy to cloud:")
		assert.ErrorIs(t, runErr, storage.ErrObjectNotFound)
		assert.Zero(t, s3Srv.listHits.Load())
		assert.Zero(t, cloudSrv.migrateCalls)

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.Children[0].State)
		assert.Equal(t, task.StateFailed, snap.Children[1].State)
		assert.Equal(t, task.StatePending, snap.Children[2].State)
		assert.Equal(t, task.StatePending, snap.Children[3].State)
	})

	t.Run("VerifyFailureShortCircuitsStartMigrate", func(t *testing.T) {
		localCli, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		srcRoot, _ := writeTestBackupFiles(t, map[string][]byte{"meta/full_meta.json": []byte("0123456789ab")})

		s3Srv := newFakeStagingS3(t, "stage-bucket")
		s3Srv.hideOnList = true
		cloudSrv := newFakeCloudServer(t, s3Srv.url, "upload/task-1/")

		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: localCli,
			BackupDir:     srcRoot,
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "verify copy to cloud:")
		assert.Zero(t, cloudSrv.migrateCalls)

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.Children[0].State)
		assert.Equal(t, task.StateSucceeded, snap.Children[1].State)
		assert.Equal(t, task.StateFailed, snap.Children[2].State)
		assert.Equal(t, task.StatePending, snap.Children[3].State)
	})

	t.Run("StartMigrateFailureLeavesJobIDUnset", func(t *testing.T) {
		localCli, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		srcRoot, _ := writeTestBackupFiles(t, map[string][]byte{"meta/full_meta.json": []byte("0123456789ab")})

		s3Srv := newFakeStagingS3(t, "stage-bucket")
		cloudSrv := newFakeCloudServer(t, s3Srv.url, "upload/task-1/")
		cloudSrv.migrateErr = "cluster not dedicated"

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudEndpoint: cloudSrv.url,
			CloudAPIKey:   "test-api-key",
			BackupStorage: localCli,
			BackupDir:     srcRoot,
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "migrate: cloud: start migrate job:")
		assert.ErrorContains(t, runErr, "cluster not dedicated")

		snap := tree.Snapshot()
		assert.Equal(t, task.StateFailed, snap.Children[3].State)
		_, err = cloudJobID.Reader().Get()
		assert.ErrorIs(t, err, task.ErrSlotUnset)
	})
}
