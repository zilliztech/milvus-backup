package migrate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func newTestApplyCloudClient(uploadPath string, migrateCalled *atomic.Bool) *fakeCloudClient {
	return &fakeCloudClient{
		applyFn: func(context.Context, string, string) (*cloud.ApplyVolumeResp, error) {
			resp := volumeResp(1, time.Now().Add(time.Hour))
			resp.UploadPath = uploadPath
			resp.VolumeName = "vol-1"
			return resp, nil
		},
		migrateFn: func(context.Context, cloud.Source, cloud.Destination) (string, error) {
			if migrateCalled != nil {
				migrateCalled.Store(true)
			}
			return "job-1", nil
		},
	}
}

func TestUploadTaskMeterPhases(t *testing.T) {
	ut := &uploadTask{logger: log.L()}
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       0,
		Total:      0,
		TotalExact: false,
		Phase:      "listing objects",
	}, ut.Meter())

	ut.copied.Store(512)
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       512,
		Total:      512,
		TotalExact: false,
		Phase:      "listing objects",
	}, ut.Meter())

	ut.discovered.Store(1024)
	ut.stage.Store(uint32(uploadStageUploading))
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       512,
		Total:      1024,
		TotalExact: true,
		Phase:      "uploading",
	}, ut.Meter())

	ut.copied.Store(1024)
	ut.stage.Store(uint32(uploadStageVerifying))
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       1024,
		Total:      1024,
		TotalExact: true,
		Phase:      "verifying",
	}, ut.Meter())
}

func TestUploadTaskScanExpectedSkipsDirPlaceholders(t *testing.T) {
	src := storagetest.NewMockClient(t)
	src.EXPECT().NewObjectIter(mock.Anything, "root/backup1/", true).
		Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
			{Key: "root/backup1/meta/", Length: 0},
			{Key: "root/backup1/meta/full_meta.json", Length: 12},
		})).Once()

	ut := &uploadTask{logger: log.L(), src: src, srcPrefix: "root/backup1/"}
	got, err := ut.scanExpected(t.Context(), "upload/task-1/")
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"upload/task-1/meta/full_meta.json": 12}, got)
	assert.EqualValues(t, 12, ut.discovered.Load())
	assert.Equal(t, uploadStageUploading, uploadStage(ut.stage.Load()))
}

func TestMigratePlanExecution(t *testing.T) {
	t.Run("UploadsVerifiesAndTriggersCloudMigrate", func(t *testing.T) {
		ctx := context.Background()
		localCli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)

		srcRoot := filepath.Join(t.TempDir(), "src", "backup1") + string(os.PathSeparator)
		destRoot := filepath.Join(t.TempDir(), "dest", "upload") + string(os.PathSeparator)

		files := map[string][]byte{
			"meta/full_meta.json":            []byte(`{"id":"1","name":"backup1"}`),
			"binlogs/insert_log/1/2/seg.bin": []byte("segment-insert-payload-bytes"),
			"binlogs/delta_log/1/2/l0.bin":   []byte("l0-delta-payload"),
		}
		var expectedBytes int64
		for rel, body := range files {
			full := filepath.Join(srcRoot, rel)
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
			require.NoError(t, os.WriteFile(full, body, 0o644))
			expectedBytes += int64(len(body))
		}

		var gotSrc cloud.Source
		var gotDest cloud.Destination
		cloudCli := &fakeCloudClient{
			applyFn: func(_ context.Context, clusterID, dir string) (*cloud.ApplyVolumeResp, error) {
				assert.Equal(t, "in01-cluster", clusterID)
				assert.Equal(t, "task-42", dir)
				resp := volumeResp(1, time.Now().Add(time.Hour))
				resp.UploadPath = destRoot
				resp.VolumeName = "stage-vol-1"
				return resp, nil
			},
			migrateFn: func(_ context.Context, source cloud.Source, dest cloud.Destination) (string, error) {
				gotSrc = source
				gotDest = dest
				return "cloud-job-99", nil
			},
		}

		cloudJobID := task.NewSlot[string]("cloud-job-id")
		// Planning builds the static 3-leaf topology without touching cloud APIs.
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-42",
			BackupName:    "backup1",
			ClusterID:     "in01-cluster",
			CloudCli:      cloudCli,
			BackupStorage: localCli,
			BackupDir:     srcRoot,
			Concurrency:   2,
			JobIDOut:      cloudJobID.Writer(),
			newVolumeStorage: func(context.Context, *credProvider, cloud.ApplyVolumeResp) (storage.Client, error) {
				return localCli, nil
			},
		}))
		require.NoError(t, err)
		pre := tree.Snapshot()
		require.Len(t, pre.Children, 3)
		assert.Equal(t, "apply-volume", pre.Children[0].Name)
		assert.Equal(t, task.RoleSetup, pre.Children[0].Role)
		assert.Equal(t, "upload", pre.Children[1].Name)
		assert.Equal(t, task.RoleWork, pre.Children[1].Role)
		assert.Equal(t, "start-migrate", pre.Children[2].Name)
		assert.Equal(t, task.RoleWork, pre.Children[2].Role)
		_, err = cloudJobID.Reader().Get()
		require.ErrorIs(t, err, task.ErrSlotUnset)

		require.NoError(t, tree.Run(ctx))

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.State)
		require.NotNil(t, snap.Meter)
		assert.Equal(t, task.UnitBytes, snap.Meter.Unit)
		assert.Equal(t, expectedBytes, snap.Meter.Done)
		assert.Equal(t, expectedBytes, snap.Meter.Total)
		assert.True(t, snap.Meter.TotalExact)

		for rel, want := range files {
			got, readErr := os.ReadFile(filepath.Join(destRoot, rel))
			require.NoError(t, readErr)
			assert.Equal(t, want, got)
		}

		assert.Equal(t, cloud.Source{StageName: "stage-vol-1", DataPath: "task-42"}, gotSrc)
		assert.Equal(t, cloud.Destination{ClusterID: "in01-cluster"}, gotDest)

		jobID, err := cloudJobID.Reader().Get()
		require.NoError(t, err)
		assert.Equal(t, "cloud-job-99", jobID)
	})

	t.Run("ApplyFailureShortCircuitsUploadAndStartMigrate", func(t *testing.T) {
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

		runErr := tree.Run(context.Background())
		assert.ErrorContains(t, runErr, "invalid api key")
		assert.False(t, migrateCalled.Load())

		snap := tree.Snapshot()
		assert.Equal(t, task.StateFailed, snap.State)
		assert.Equal(t, task.StateFailed, snap.Children[0].State)
		assert.Equal(t, task.StatePending, snap.Children[1].State)
		assert.Equal(t, task.StatePending, snap.Children[2].State)
		_, err = cloudJobID.Reader().Get()
		assert.ErrorIs(t, err, task.ErrSlotUnset)
	})

	t.Run("VerifyFailureShortCircuitsStartMigrate", func(t *testing.T) {
		localCli, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		srcRoot := filepath.Join(t.TempDir(), "backup1") + string(os.PathSeparator)
		require.NoError(t, os.MkdirAll(filepath.Join(srcRoot, "meta"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(srcRoot, "meta", "full_meta.json"), []byte("0123456789ab"), 0o644))

		dest := storagetest.NewMockClient(t)
		dest.EXPECT().Config().Return(storage.Config{Bucket: "dest"}).Maybe()
		dest.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil).Once()
		// Destination listing comes back empty so verification detects the missing object.
		dest.EXPECT().NewObjectIter(mock.Anything, "upload/task-1/", true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()

		var migrateCalled atomic.Bool
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      newTestApplyCloudClient("upload/task-1/", &migrateCalled),
			BackupStorage: localCli,
			BackupDir:     srcRoot,
			newVolumeStorage: func(context.Context, *credProvider, cloud.ApplyVolumeResp) (storage.Client, error) {
				return dest, nil
			},
		}))
		require.NoError(t, err)

		runErr := tree.Run(context.Background())
		assert.ErrorContains(t, runErr, "verify copy to cloud")
		assert.False(t, migrateCalled.Load())

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.Children[0].State)
		assert.Equal(t, task.StateFailed, snap.Children[1].State)
		assert.Equal(t, task.StatePending, snap.Children[2].State)
	})

	t.Run("CopyFailureSkipsVerifyAndShortCircuitsStartMigrate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			localCli, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
			require.NoError(t, err)
			srcRoot := filepath.Join(t.TempDir(), "backup1") + string(os.PathSeparator)
			require.NoError(t, os.MkdirAll(filepath.Join(srcRoot, "meta"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(srcRoot, "meta", "full_meta.json"), []byte("0123456789ab"), 0o644))

			// dest carries no NewObjectIter expectation, so verify cannot run on copy failure.
			dest := storagetest.NewMockClient(t)
			dest.EXPECT().Config().Return(storage.Config{Bucket: "dest"}).Maybe()
			dest.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(errors.New("stream upload failed"))

			var migrateCalled atomic.Bool
			tree, err := task.NewTree(Plan(PlanArgs{
				TaskID:        "task-1",
				BackupName:    "backup1",
				ClusterID:     "cluster-1",
				CloudCli:      newTestApplyCloudClient("upload/task-1/", &migrateCalled),
				BackupStorage: localCli,
				BackupDir:     srcRoot,
				newVolumeStorage: func(context.Context, *credProvider, cloud.ApplyVolumeResp) (storage.Client, error) {
					return dest, nil
				},
			}))
			require.NoError(t, err)

			runErr := tree.Run(context.Background())
			assert.ErrorContains(t, runErr, "copy to cloud")
			assert.ErrorContains(t, runErr, "stream upload failed")
			assert.False(t, migrateCalled.Load())

			snap := tree.Snapshot()
			assert.Equal(t, task.StateSucceeded, snap.Children[0].State)
			assert.Equal(t, task.StateFailed, snap.Children[1].State)
			assert.Equal(t, task.StatePending, snap.Children[2].State)
		})
	})

	t.Run("DescribesPlannedLeaves", func(t *testing.T) {
		s3Src := storagetest.NewMockClient(t)
		s3Src.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderS3, Bucket: "my-bucket"}).Once()

		tree, err := task.NewTree(Plan(PlanArgs{
			BackupName:    "backup1",
			ClusterID:     "in01-abc",
			BackupStorage: s3Src,
			BackupDir:     "root/backup1/",
			Concurrency:   4,
		}))
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "migrate", snap.Name)
		assert.Equal(t, task.KindSerial, snap.Kind)
		assert.Equal(t, "backup=backup1", snap.Desc)
		require.Len(t, snap.Children, 3)
		assert.Equal(t, task.RoleSetup, snap.Children[0].Role)
		assert.Equal(t, "cluster=in01-abc", snap.Children[0].Desc)
		assert.Equal(t, task.RoleWork, snap.Children[1].Role)
		assert.Equal(t, "src=s3://my-bucket/root/backup1/, mode=streaming, concurrency=4", snap.Children[1].Desc)
		assert.Equal(t, task.RoleWork, snap.Children[2].Role)
		assert.Equal(t, "cluster=in01-abc", snap.Children[2].Desc)

		defaultTree, err := task.NewTree(Plan(PlanArgs{
			BackupName: "backup1",
			ClusterID:  "in01-abc",
			BackupDir:  "root/backup1/",
		}))
		require.NoError(t, err)
		assert.Equal(t, "src=root/backup1/, mode=streaming", defaultTree.Snapshot().Children[1].Desc)
	})
}
