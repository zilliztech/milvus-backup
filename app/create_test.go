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

	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/collref"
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

func newCreateTestParams() *cfg.Config {
	params := cfg.New()
	params.Backup.Concurrency.Collections.Val = 4
	return params
}

func noopDiscover(_ context.Context, _ *cfg.Config, _ backup.Option) (backup.Discovery, error) {
	return backup.Discovery{
		MilvusVersion: "2.6.0",
		Strategy:      backup.StrategyBulkFlush,
	}, nil
}

// errorSeq fails the listing on its first iteration, standing in for listing
// errors surfaced through the sequence.
func errorSeq(err error) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		yield(storage.ObjectAttr{}, err)
	}
}

func TestStartCreateBackup(t *testing.T) {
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

	forbidDiscover := func(t *testing.T) discoverBackupFunc {
		t.Helper()
		return func(context.Context, *cfg.Config, backup.Option) (backup.Discovery, error) {
			t.Fatal("discover must not run after storage admission fails")
			return backup.Discovery{}, nil
		}
	}

	t.Run("SubmitsTreeAndExposesAliasLookup", func(t *testing.T) {
		params := newCreateTestParams()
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
		params := newCreateTestParams()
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

	t.Run("FailsWithoutRegisteringWhenEnsureBucketFails", func(t *testing.T) {
		params := newCreateTestParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		createErr := errors.New("create bucket denied")
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(false, nil).Once()
		backupStorage.EXPECT().CreateBucket(mock.Anything).Return(createErr).Once()

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			forbidDiscover(t), stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.ErrorIs(t, err, createErr)
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("RefusesExistingBackupDir", func(t *testing.T) {
		params := newCreateTestParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: backupDir + "meta"}})).Once()

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			forbidDiscover(t), stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.ErrorContains(t, err, "backup with name backup1 already exist")
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("BackupDirListFailureIsStorageNotReady", func(t *testing.T) {
		params := newCreateTestParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		denied := errors.New("list denied")
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).Return(errorSeq(denied)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{Bucket: "dest-bucket"})

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			forbidDiscover(t), stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, denied)
		assert.ErrorContains(t, err, backupDir)
		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("RefusesIncompatibleDirectCopyWithoutRegistering", func(t *testing.T) {
		params := newCreateTestParams()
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

		mgr := task.NewManager()
		err := startCreateBackup(context.Background(), params, mgr, milvusStorage, backupStorage,
			forbidDiscover(t), stubPlan(t),
			CreateBackupRequest{TaskID: "task-1", Option: backup.Option{BackupName: "backup1"}})

		assert.ErrorContains(t, err, "direct copy is not supported")
		assert.NotErrorIs(t, err, ErrStorageNotReady)
		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("SourcePreflightFailureAllowsRetryWithSameRequest", func(t *testing.T) {
		source := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		params := newCreateTestParams()
		params.Milvus.Storage.RootPath.Val = "instance/"
		mgr := task.NewManager()
		req := CreateBackupRequest{TaskID: "retry-id", Option: backup.Option{BackupName: "retry_backup"}}
		denied := errors.New("list access denied")
		source.EXPECT().NewObjectIter(mock.Anything, "instance/insert_log/", true).Return(errorSeq(denied)).Once()
		source.EXPECT().Config().Return(storage.Config{Bucket: "source-bucket"})

		err := startCreateBackup(context.Background(), params, mgr, source, dest,
			forbidDiscover(t), stubPlan(t), req)

		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, denied)
		assert.ErrorContains(t, err, "source-bucket")
		_, snapErr := mgr.Snapshot(req.TaskID)
		assert.ErrorIs(t, snapErr, task.ErrNotFound)

		// Reuse the same request after access becomes available.
		source.EXPECT().NewObjectIter(mock.Anything, "instance/insert_log/", true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: "first"}})).Once()
		dest.EXPECT().BucketExist(mock.Anything, mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)).Return(true, nil).Once()
		dest.EXPECT().NewObjectIter(mock.Anything, mpath.BackupDir(params.Backup.Storage.RootPath.Val, "retry_backup"), false).
			Return(storagetest.NewMockObjectIterator(nil)).Once()
		dest.EXPECT().Config().Return(storage.Config{})

		require.NoError(t, startCreateBackup(context.Background(), params, mgr, source, dest,
			noopDiscover, stubPlan(t), req))
		snap, err := mgr.Wait(context.Background(), req.TaskID)
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
	})

	t.Run("BoundsSourcePreflightDeadlineAndPreservesCancellation", func(t *testing.T) {
		source := storagetest.NewMockClient(t)
		dest := storagetest.NewMockClient(t)
		mgr := task.NewManager()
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

		err := startCreateBackup(ctx, newCreateTestParams(), mgr, source, dest,
			forbidDiscover(t), stubPlan(t),
			CreateBackupRequest{TaskID: "cancel", Option: backup.Option{BackupName: "cancel_backup"}})
		assert.ErrorIs(t, err, ErrStorageNotReady)
		assert.ErrorIs(t, err, context.Canceled)
		_, snapErr := mgr.Snapshot("cancel")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)
	})

	t.Run("DiscoverFailureLeavesNoTaskRegistered", func(t *testing.T) {
		params := newCreateTestParams()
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

	t.Run("MetaOnlySkipsSourcePreflightAndCopier", func(t *testing.T) {
		params := newCreateTestParams()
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

func TestPlanCreateBackup(t *testing.T) {
	t.Run("BuildsTreeWithoutCreatingMissingBucket", func(t *testing.T) {
		params := newCreateTestParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderS3, Bucket: "src-bucket"})
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderS3, Bucket: "dst-bucket"})
		// CreateBucket is intentionally not expected: planning must stay read-only.
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(false, nil).Once()

		discoverFn := func(_ context.Context, _ *cfg.Config, _ backup.Option) (backup.Discovery, error) {
			return backup.Discovery{
				MilvusVersion: "2.6.0",
				Strategy:      backup.StrategyBulkFlush,
				DBNames:       []string{"default"},
				Collections:   []collref.Name{collref.New("default", "c1")},
			}, nil
		}

		tree, err := buildCreateBackupTree(context.Background(), params, milvusStorage, backupStorage,
			discoverFn, backup.Plan,
			CreateBackupRequest{Option: backup.Option{BackupName: "backup1"}}, false)
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "backup", snap.Name)
		assert.Equal(t, task.StatePending, snap.State)
		assert.Equal(t, "name=backup1, format=binlog, strategy=bulk_flush", snap.Desc)
		assert.Equal(t, "backup1", snap.Labels[backup.LabelBackupName])
	})

	t.Run("RefusesExistingBackupDirWhenBucketExists", func(t *testing.T) {
		params := newCreateTestParams()
		backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
		backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, "backup1")
		milvusStorage := storagetest.NewMockClient(t)
		backupStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().NewObjectIter(mock.Anything, mock.Anything, true).Return(storagetest.NewMockObjectIterator(nil)).Once()
		backupStorage.EXPECT().BucketExist(mock.Anything, backupRoot).Return(true, nil).Once()
		backupStorage.EXPECT().NewObjectIter(mock.Anything, backupDir, false).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: backupDir + "meta"}})).Once()

		discoverFn := func(context.Context, *cfg.Config, backup.Option) (backup.Discovery, error) {
			t.Fatal("discover must not run when backup dir already exists")
			return backup.Discovery{}, nil
		}

		tree, err := buildCreateBackupTree(context.Background(), params, milvusStorage, backupStorage,
			discoverFn, backup.Plan,
			CreateBackupRequest{Option: backup.Option{BackupName: "backup1"}}, false)
		assert.Nil(t, tree)
		assert.ErrorContains(t, err, "backup with name backup1 already exist")
	})
}
