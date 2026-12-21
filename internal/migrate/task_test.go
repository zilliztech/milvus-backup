package migrate

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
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

func TestUploadTaskMeterPhases(t *testing.T) {
	ut := &uploadTask{logger: log.L()}
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       0,
		Total:      0,
		TotalExact: false,
		Phase:      "listing objects",
	}, ut.Meter())

	ut.discovered.Store(1024)
	ut.stage.Store(uint32(uploadStageUploading))
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       0,
		Total:      1024,
		TotalExact: true,
		Phase:      "uploading",
	}, ut.Meter())

	ut.stage.Store(uint32(uploadStageVerifying))
	assert.Equal(t, task.Meter{
		Unit:       task.UnitBytes,
		Done:       0,
		Total:      1024,
		TotalExact: true,
		Phase:      "verifying",
	}, ut.Meter())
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
			newVolumeStorage: func(context.Context, *volume, cloud.ApplyVolumeResp) (storage.Client, error) {
				return localCli, nil
			},
		}))
		require.NoError(t, err)
		pre := tree.Snapshot()
		require.Len(t, pre.Children, 3)
		assert.Equal(t, "apply-volume", pre.Children[0].Name)
		assert.Equal(t, "upload", pre.Children[1].Name)
		assert.Equal(t, "start-migrate", pre.Children[2].Name)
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
		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      cloudCli,
			BackupStorage: storagetest.NewMockClient(t),
			BackupDir:     "root/backup1/",
			JobIDOut:      cloudJobID.Writer(),
		}))
		require.NoError(t, err)

		runErr := tree.Run(context.Background())
		require.ErrorContains(t, runErr, "invalid api key")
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
		src := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		src.EXPECT().Config().Return(storage.Config{Bucket: "src"}).Maybe()
		dest.EXPECT().Config().Return(storage.Config{Bucket: "dest"}).Maybe()

		objs := []storage.ObjectAttr{{Key: "root/backup1/meta/full_meta.json", Length: 12}}
		src.EXPECT().NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(storagetest.NewMockObjectIterator(objs)).Times(2)
		src.EXPECT().GetObject(mock.Anything, "root/backup1/meta/full_meta.json").
			Return(&storage.Object{
				Length: 12,
				Body:   io.NopCloser(strings.NewReader("0123456789ab")),
			}, nil).Once()
		dest.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil).Once()
		// Destination listing comes back empty so verification detects the missing object.
		dest.EXPECT().NewObjectIter(mock.Anything, "upload/task-1/", true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()

		var migrateCalled atomic.Bool
		cloudCli := &fakeCloudClient{
			applyFn: func(context.Context, string, string) (*cloud.ApplyVolumeResp, error) {
				resp := volumeResp(1, time.Now().Add(time.Hour))
				resp.UploadPath = "upload/task-1/"
				resp.VolumeName = "vol-1"
				return resp, nil
			},
			migrateFn: func(context.Context, cloud.Source, cloud.Destination) (string, error) {
				migrateCalled.Store(true)
				return "job-1", nil
			},
		}

		tree, err := task.NewTree(Plan(PlanArgs{
			TaskID:        "task-1",
			BackupName:    "backup1",
			ClusterID:     "cluster-1",
			CloudCli:      cloudCli,
			BackupStorage: src,
			BackupDir:     "root/backup1/",
			newVolumeStorage: func(context.Context, *volume, cloud.ApplyVolumeResp) (storage.Client, error) {
				return dest, nil
			},
		}))
		require.NoError(t, err)

		runErr := tree.Run(context.Background())
		require.ErrorContains(t, runErr, "verify copy to cloud")
		assert.False(t, migrateCalled.Load())

		snap := tree.Snapshot()
		assert.Equal(t, task.StateSucceeded, snap.Children[0].State)
		assert.Equal(t, task.StateFailed, snap.Children[1].State)
		assert.Equal(t, task.StatePending, snap.Children[2].State)
	})
}
