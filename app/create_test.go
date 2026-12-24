package app

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/backup"
	"github.com/zilliztech/milvus-backup/core/tasklet"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

// expectClientConfigs teaches both mock clients everything a clean admission
// runs: the config probe NewCopier does to build the storage copier, the source
// list preflight, and the artifact dir preflight finding the dir free.
func expectClientConfigs(t *testing.T, milvusStorage, backupStorage *storagetest.MockClient, backupDir string) {
	t.Helper()

	milvusStorage.EXPECT().Config().Return(storage.Config{})
	milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
	backupStorage.EXPECT().Config().Return(storage.Config{})
	backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(storagetest.NewMockObjectIterator(nil)).Once()
}

func TestNewBackupJob(t *testing.T) {
	t.Run("RegistersJobInTheTaskManager", func(t *testing.T) {
		params := cfg.New()
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupDir)
		store := jobstate.NewStore()

		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		require.NoError(t, err)
		require.NotNil(t, job)
		status, err := store.GetBackupTask("task-1")
		require.NoError(t, err)
		assert.Equal(t, "backup1", status.Name)
		assert.Equal(t, jobstate.BackupStateInitial, status.State)
	})

	t.Run("RefusesSecondLiveJobWithSameName", func(t *testing.T) {
		params := cfg.New()
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupDir)
		expectClientConfigs(t, milvusStorage, backupStorage, backupDir)
		store := jobstate.NewStore()

		_, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})
		require.NoError(t, err)

		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-2", Option: backup.Option{BackupName: "backup1"}})

		assert.Nil(t, job)
		assert.ErrorContains(t, err, "existing task")
	})

	t.Run("RefusesExistingBackupDir", func(t *testing.T) {
		params := cfg.New()
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: backupDir + "meta"}})).Once()

		store := jobstate.NewStore()
		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		// A taken name is a conflict, not an unreachable storage: the caller
		// gets a plain failure, and no job is left registered.
		assert.Nil(t, job)
		assert.ErrorContains(t, err, "backup with name backup1 already exist")
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, err = store.GetBackupTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
		_, err = store.GetBackupTaskByName("backup1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("BackupDirListFailureIsStorageNotReady", func(t *testing.T) {
		params := cfg.New()
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		denied := errors.New("list denied")
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(errorSeq(denied)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{Bucket: "dest-bucket"})

		store := jobstate.NewStore()
		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		// The dir check is storage admission like the source preflight: the
		// caller may retry the same request once storage recovers.
		assert.Nil(t, job)
		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, denied)
		assert.ErrorContains(t, err, backupDir)
		_, err = store.GetBackupTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("RefusesIncompatibleDirectCopyWithoutRegisteringJob", func(t *testing.T) {
		params := cfg.New()
		params.Transfer.Mode.Val = cfg.TransferDirect
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAWS})
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAzure})
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(storagetest.NewMockObjectIterator(nil)).Once()

		store := jobstate.NewStore()
		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.Nil(t, job)
		assert.ErrorContains(t, err, "direct copy is not supported")
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, err = store.GetBackupTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
		_, err = store.GetBackupTaskByName("backup1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("RefusesInvalidTransferModeWithoutRegisteringJob", func(t *testing.T) {
		params := cfg.New()
		params.Transfer.Mode.Val = "invalid"
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(storagetest.NewMockObjectIterator(nil)).Once()

		store := jobstate.NewStore()
		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.Nil(t, job)
		assert.ErrorContains(t, err, "unsupported copy mode")
		_, err = store.GetBackupTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
		_, err = store.GetBackupTaskByName("backup1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})
}

func TestNewBackupJobPreflight(t *testing.T) {
	t.Run("FailureLeavesNoJobAndSameRequestCanRetry", func(t *testing.T) {
		source := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		params := cfg.New()
		params.Milvus.Storage.RootPath.Val = "instance/"
		store := jobstate.NewStore()
		req := CreateBackupRequest{TaskID: "retry-id", Option: backup.Option{BackupName: "retry_backup"}}
		denied := errors.New("list access denied")
		source.EXPECT().NewObjectIter(mock.Anything, "instance/insert_log/", true).Return(errorSeq(denied)).Once()
		source.EXPECT().Config().Return(storage.Config{Bucket: "source-bucket"})

		job, err := newBackupJob(context.Background(), params, store, source, dest, req)

		assert.Nil(t, job)
		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, denied)
		assert.ErrorContains(t, err, "source-bucket")
		_, err = store.GetBackupTask(req.TaskID)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
		_, err = store.GetBackupTaskByName(req.Option.BackupName)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)

		// Reuse the same client and request after access becomes available.
		source.EXPECT().NewObjectIter(mock.Anything, "instance/insert_log/", true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: "first"}})).Once()
		dest.EXPECT().NewObjectIter(mock.Anything, mpath.BackupDir(params.Backup.Storage.RootPath.Val, "retry_backup"), false).
			Return(storagetest.NewMockObjectIterator(nil)).Once()
		dest.EXPECT().Config().Return(storage.Config{})
		job, err = newBackupJob(context.Background(), params, store, source, dest, req)
		require.NoError(t, err)
		assert.NotNil(t, job)
		status, err := store.GetBackupTask(req.TaskID)
		require.NoError(t, err)
		assert.Equal(t, req.Option.BackupName, status.Name)
	})

	t.Run("MetaOnlyDoesNotListSourceOrBuildCopier", func(t *testing.T) {
		source := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		dest.EXPECT().NewObjectIter(mock.Anything, mpath.BackupDir(cfg.New().Backup.Storage.RootPath.Val, "meta_backup"), false).
			Return(storagetest.NewMockObjectIterator(nil)).Once()
		params := cfg.New()
		params.Transfer.Mode.Val = cfg.TransferDirect
		job, err := newBackupJob(context.Background(), params, jobstate.NewStore(), source, dest,
			CreateBackupRequest{TaskID: "meta", Option: backup.Option{BackupName: "meta_backup", Strategy: backup.StrategyMetaOnly}})
		assert.NoError(t, err)
		assert.NotNil(t, job)
	})

	t.Run("BoundsListDeadlineAndPreservesCancellation", func(t *testing.T) {
		source := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		store := jobstate.NewStore()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		source.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).RunAndReturn(func(probeCtx context.Context, _ string, _ bool) iter.Seq2[storage.ObjectAttr, error] {
			deadline, ok := probeCtx.Deadline()
			assert.True(t, ok)
			assert.WithinDuration(t, time.Now().Add(10*time.Second), deadline, time.Second)
			return func(yield func(storage.ObjectAttr, error) bool) {
				cancel()
				<-probeCtx.Done()
				yield(storage.ObjectAttr{}, context.Canceled)
			}
		}).Once()
		source.EXPECT().Config().Return(storage.Config{})
		job, err := newBackupJob(ctx, cfg.New(), store, source, dest,
			CreateBackupRequest{TaskID: "cancel", Option: backup.Option{BackupName: "cancel_backup"}})
		assert.Nil(t, job)
		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, context.Canceled)
		_, err = store.GetBackupTask("cancel")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})
}

// stubTasklet stands in for a job's underlying tasklet so job lifecycle tests
// can control settlement without cloud storage or Milvus behind the run.
type stubTasklet struct{ err error }

func (s stubTasklet) Execute(context.Context) error { return s.err }

func newStubBackupJob(t *testing.T, store *jobstate.Store, taskID string, task tasklet.Tasklet) *BackupJob {
	t.Helper()
	tracker, err := store.AddBackupTask(taskID, "backup1")
	require.NoError(t, err)
	return &BackupJob{task: task, tracker: tracker, done: make(chan struct{})}
}

func TestBackupJobRun(t *testing.T) {
	t.Run("SuccessSettlesTheStatus", func(t *testing.T) {
		store := jobstate.NewStore()
		job := newStubBackupJob(t, store, "task-1", stubTasklet{})

		// Run is fire-and-forget; the outcome is read back through Wait.
		job.Run(context.Background())
		status, err := job.Wait(context.Background())
		require.NoError(t, err)
		assert.Equal(t, jobstate.BackupStateSuccess, status.State)
		assert.False(t, status.EndTime.IsZero())
		assert.True(t, status.Terminal())

		// The store sees the same settlement the Wait answered with.
		stored, err := store.GetBackupTask("task-1")
		require.NoError(t, err)
		assert.Equal(t, jobstate.BackupStateSuccess, stored.State)
	})

	t.Run("FailureLandsInTheStatus", func(t *testing.T) {
		store := jobstate.NewStore()
		job := newStubBackupJob(t, store, "task-1", stubTasklet{err: errors.New("boom")})

		job.Run(context.Background())
		status, err := job.Wait(context.Background())
		require.NoError(t, err)
		assert.Equal(t, jobstate.BackupStateFail, status.State)
		assert.Equal(t, "boom", status.ErrorMessage)
		assert.False(t, status.EndTime.IsZero())
		assert.True(t, status.Terminal())
	})
}

func TestBackupJobWait(t *testing.T) {
	t.Run("StopsWhenContextCanceled", func(t *testing.T) {
		store := jobstate.NewStore()
		job := newStubBackupJob(t, store, "task-1", stubTasklet{})

		// The job never runs, so only the context can release the wait.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := job.Wait(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestBackupCopierOpt(t *testing.T) {
	tests := []struct {
		name         string
		mode         string
		concurrency  int
		thresholdMiB int64
		want         storage.CopierOpt
		wantErr      string
	}{
		{
			name:         "EmptyDefaultsToAuto",
			mode:         "",
			concurrency:  16,
			thresholdMiB: 64,
			want: storage.CopierOpt{
				Mode:               storage.CopyModeAuto,
				Concurrency:        16,
				MultipartThreshold: 64 * mib,
			},
		},
		{
			name:         "DirectModeAndZeroThreshold",
			mode:         cfg.TransferDirect,
			concurrency:  32,
			thresholdMiB: 0,
			want: storage.CopierOpt{
				Mode:               storage.CopyModeDirect,
				Concurrency:        32,
				MultipartThreshold: 0,
			},
		},
		{
			name:         "StreamingMode",
			mode:         cfg.TransferStreaming,
			concurrency:  8,
			thresholdMiB: 500,
			want: storage.CopierOpt{
				Mode:               storage.CopyModeStreaming,
				Concurrency:        8,
				MultipartThreshold: 500 * mib,
			},
		},
		{
			name:    "InvalidModeReturnsError",
			mode:    "bogus",
			wantErr: "unsupported copy mode",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := cfg.New()
			params.Transfer.Mode.Val = tt.mode
			params.Transfer.Concurrency.Val = tt.concurrency
			params.Transfer.MultipartCopyThresholdMiB.Val = tt.thresholdMiB

			got, err := backupCopierOpt(params)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewBackupCopier(t *testing.T) {
	localSrc, err := storage.NewClient(context.Background(), storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	localDest, err := storage.NewClient(context.Background(), storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	tests := []struct {
		name string
		mode string
	}{
		{name: "DefaultAuto", mode: ""},
		{name: "Auto", mode: cfg.TransferAuto},
		{name: "Direct", mode: cfg.TransferDirect},
		{name: "Streaming", mode: cfg.TransferStreaming},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := cfg.New()
			params.Transfer.Mode.Val = tt.mode
			params.Transfer.Concurrency.Val = 8
			params.Transfer.MultipartCopyThresholdMiB.Val = 64

			cp, err := newBackupCopier(params, localSrc, localDest)
			require.NoError(t, err)
			assert.NotNil(t, cp)
		})
	}
}

// errorSeq fails the listing on its first iteration, standing in for listing
// errors surfaced through the sequence.
func errorSeq(err error) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		yield(storage.ObjectAttr{}, err)
	}
}
