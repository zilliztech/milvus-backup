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
	"github.com/zilliztech/milvus-backup/internal/task"
)

// expectClientConfigs teaches both mock clients everything a clean admission
// runs: the config probe NewCopier does to build the storage copier, the source
// list preflight, the backup bucket check, and the artifact dir preflight
// finding the dir free.
func expectClientConfigs(t *testing.T, milvusStorage, backupStorage *storagetest.MockClient, backupRoot, backupDir string) {
	t.Helper()

	milvusStorage.EXPECT().Config().Return(storage.Config{})
	milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
	backupStorage.EXPECT().Config().Return(storage.Config{})
	backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
	backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(storagetest.NewMockObjectIterator(nil)).Once()
}

func TestNewBackupJob(t *testing.T) {
	t.Run("RegistersJobInTheTaskManager", func(t *testing.T) {
		params := cfg.New()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)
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

	t.Run("FailsWithoutRegisteringJobWhenEnsureBucketFails", func(t *testing.T) {
		params := cfg.New()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		createErr := errors.New("create bucket denied")
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(false, nil).Once()
		backupStorage.EXPECT().CreateBucket(mock.Anything).Return(createErr).Once()
		store := jobstate.NewStore()

		job, err := newBackupJob(context.Background(), params, store, milvusStorage, backupStorage,
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.Nil(t, job)
		assert.ErrorIs(t, err, createErr)
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, err = store.GetBackupTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("RefusesSecondLiveJobWithSameName", func(t *testing.T) {
		params := cfg.New()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)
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
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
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
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		denied := errors.New("list denied")
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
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
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAWS})
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAzure})
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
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
		dest.EXPECT().BucketExist(mock.Anything, mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)).Return(true, nil).Once()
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
		params := cfg.New()
		params.Transfer.Mode.Val = cfg.TransferDirect
		dest.EXPECT().BucketExist(mock.Anything, mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)).Return(true, nil).Once()
		dest.EXPECT().NewObjectIter(mock.Anything, mpath.BackupDir(params.Backup.Storage.RootPath.Val, "meta_backup"), false).
			Return(storagetest.NewMockObjectIterator(nil)).Once()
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

// errorSeq fails the listing on its first iteration, standing in for listing
// errors surfaced through the sequence.
func errorSeq(err error) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		yield(storage.ObjectAttr{}, err)
	}
}

func TestStartCreateBackup(t *testing.T) {
	newCreateParams := func() *cfg.Config {
		params := cfg.New()
		params.Backup.Concurrency.Collections.Val = 4
		return params
	}

	noopDiscover := func(_ context.Context, _ *cfg.Config, _ backup.Option) (backup.Discovery, error) {
		return backup.Discovery{
			MilvusVersion: "2.6.0",
			Strategy:      backup.StrategyBulkFlush,
		}, nil
	}

	stubPlan := func(t *testing.T) planBackupFunc {
		t.Helper()
		return func(args backup.PlanArgs) (task.Node, error) {
			// Validate real PlanArgs wiring without opening network clients.
			realRoot, err := backup.Plan(args)
			require.NoError(t, err)
			_, err = task.NewTree(realRoot)
			require.NoError(t, err)

			return task.LeafFunc("backup", func(context.Context) error {
				return nil
			}).WithLabels(task.Labels{backup.LabelBackupName: args.Option.BackupName}), nil
		}
	}

	t.Run("SubmitsTreeAndExposesAliasLookup", func(t *testing.T) {
		params := newCreateParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			noopDiscover, stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})
		require.NoError(t, err)

		snap, err := mgr.Wait(context.Background(), "task-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)

		id, aliasSnap, err := NewGetBackupTask(mgr).Execute(context.Background(), GetBackupTaskRequest{Name: "backup1"})
		require.NoError(t, err)
		assert.Equal(t, "task-1", id)
		assert.Equal(t, "backup1", aliasSnap.Labels[backup.LabelBackupName])
	})

	t.Run("RefusesDuplicateNameInFlight", func(t *testing.T) {
		params := newCreateParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)

		mgr := task.NewManager()
		gate := make(chan struct{})
		defer func() {
			close(gate)
			_, _ = mgr.Wait(context.Background(), "task-0")
		}()

		existing, err := task.NewTree(task.LeafFunc("backup", func(context.Context) error {
			<-gate
			return nil
		}).WithLabels(task.Labels{backup.LabelBackupName: "backup1"}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("task-0", existing,
			task.WithExclusiveKey("backup:backup1"),
			task.WithAlias(backupCreateAlias("backup1"))))

		err = startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			noopDiscover, stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})
		assert.ErrorIs(t, err, task.ErrConflict)

		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)

		id, _, aliasErr := NewGetBackupTask(mgr).Execute(context.Background(), GetBackupTaskRequest{Name: "backup1"})
		require.NoError(t, aliasErr)
		assert.Equal(t, "task-0", id)
	})

	t.Run("DiscoverFailureLeavesNoTaskRegistered", func(t *testing.T) {
		params := newCreateParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		expectClientConfigs(t, milvusStorage, backupStorage, backupRoot, backupDir)

		discoverErr := errors.New("milvus unreachable")
		discoverFn := func(context.Context, *cfg.Config, backup.Option) (backup.Discovery, error) {
			return backup.Discovery{}, discoverErr
		}

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			discoverFn, stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})
		assert.ErrorIs(t, err, discoverErr)

		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("StorageAdmissionFailureStopsBeforeDiscover", func(t *testing.T) {
		params := newCreateParams()
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		denied := errors.New("list denied")
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(errorSeq(denied)).Once()
		milvusStorage.EXPECT().Config().Return(storage.Config{Bucket: "src"})

		discoverFn := func(context.Context, *cfg.Config, backup.Option) (backup.Discovery, error) {
			t.Fatal("discover must not run after storage admission fails")
			return backup.Discovery{}, nil
		}

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			discoverFn, stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})
		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, denied)
	})

	t.Run("MetaOnlySkipsSourcePreflightAndCopier", func(t *testing.T) {
		params := newCreateParams()
		params.Transfer.Mode.Val = cfg.TransferDirect
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "meta_backup")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{}).Maybe()

		discoverFn := func(_ context.Context, _ *cfg.Config, _ backup.Option) (backup.Discovery, error) {
			return backup.Discovery{MilvusVersion: "2.6.0", Strategy: backup.StrategyMetaOnly}, nil
		}

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			discoverFn, stubPlan(t),
			CreateBackupRequest{TaskID: "meta-1", Option: backup.Option{BackupName: "meta_backup", Strategy: backup.StrategyMetaOnly}})
		require.NoError(t, err)

		snap, err := mgr.Wait(context.Background(), "meta-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
	})
}
