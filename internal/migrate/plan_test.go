package migrate

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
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
	"github.com/zilliztech/milvus-backup/internal/client/cloud"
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

func stagingCloudClient(s3URL, uploadPath string, onMigrate func(cloud.Source, cloud.Destination)) *fakeCloudClient {
	return &fakeCloudClient{
		applyFn: func(context.Context, string, string) (*cloud.ApplyVolumeResp, error) {
			resp := volumeResp(1, time.Now().Add(time.Hour))
			resp.Cloud = cfg.ProviderAWS
			resp.Endpoint = s3URL
			resp.Region = "us-west-2"
			resp.BucketName = "stage-bucket"
			resp.UploadPath = uploadPath
			resp.VolumeName = "stage-vol-1"
			return resp, nil
		},
		migrateFn: func(_ context.Context, src cloud.Source, dst cloud.Destination) (string, error) {
			if onMigrate != nil {
				onMigrate(src, dst)
			}
			return "cloud-job-99", nil
		},
	}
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

		var gotSrc cloud.Source
		var gotDest cloud.Destination
		cloudCli := stagingCloudClient(s3Srv.url, "volumes/stage-vol-1/task-42/", func(src cloud.Source, dst cloud.Destination) {
			gotSrc = src
			gotDest = dst
		})

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-42",
			BackupName:    "backup1",
			ClusterID:     "in01-cluster",
			CloudCli:      cloudCli,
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
		assert.Equal(t, cloud.Source{StageName: "stage-vol-1", DataPath: "task-42"}, gotSrc)
		assert.Equal(t, cloud.Destination{ClusterID: "in01-cluster"}, gotDest)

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
		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-dir",
			BackupName:    "backup1",
			ClusterID:     "in01-cluster",
			CloudCli:      stagingCloudClient(s3Srv.url, "upload/task-dir/", nil),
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
		var migrateCalled atomic.Bool
		cloudCli := &fakeCloudClient{
			applyFn: func(context.Context, string, string) (*cloud.ApplyVolumeResp, error) {
				return nil, errors.New("invalid api key")
			},
			migrateFn: func(context.Context, cloud.Source, cloud.Destination) (string, error) {
				migrateCalled.Store(true)
				return "", nil
			},
		}

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		src := storagetest.NewMockClient(t)
		src.EXPECT().Config().Return(storage.Config{}).Maybe()
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      cloudCli,
			BackupStorage: src,
			BackupDir:     "root/backup1/",
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "invalid api key")
		assert.False(t, migrateCalled.Load())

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

		var migrateCalled atomic.Bool
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      stagingCloudClient(s3Srv.url, "upload/task-1/", func(cloud.Source, cloud.Destination) { migrateCalled.Store(true) }),
			BackupStorage: src,
			BackupDir:     "root/backup1/",
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "copy to cloud:")
		assert.ErrorIs(t, runErr, storage.ErrObjectNotFound)
		assert.Zero(t, s3Srv.listHits.Load())
		assert.False(t, migrateCalled.Load())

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

		var migrateCalled atomic.Bool
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      stagingCloudClient(s3Srv.url, "upload/task-1/", func(cloud.Source, cloud.Destination) { migrateCalled.Store(true) }),
			BackupStorage: localCli,
			BackupDir:     srcRoot,
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "verify copy to cloud:")
		assert.False(t, migrateCalled.Load())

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
		cloudCli := stagingCloudClient(s3Srv.url, "upload/task-1/", nil)
		cloudCli.migrateFn = func(context.Context, cloud.Source, cloud.Destination) (string, error) {
			return "", errors.New("cluster not dedicated")
		}

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      cloudCli,
			BackupStorage: localCli,
			BackupDir:     srcRoot,
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		runErr := tree.Run(t.Context())
		assert.ErrorContains(t, runErr, "migrate: cluster not dedicated")

		snap := tree.Snapshot()
		assert.Equal(t, task.StateFailed, snap.Children[3].State)
		_, err = cloudJobID.Reader().Get()
		assert.ErrorIs(t, err, task.ErrSlotUnset)
	})
}
