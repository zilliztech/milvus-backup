package app

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestStartDelete(t *testing.T) {
	t.Run("DeletesEveryObjectUnderTheBackupDir", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{}).Maybe()

		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		objs := []storage.ObjectAttr{
			{Key: "root/backup1/meta/full_meta.json", Length: 10},
			{Key: "root/backup1/data/1.parquet", Length: 100},
			{Key: "root/backup1/data/2.parquet", Length: 200},
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(storagetest.NewMockObjectIterator(objs)).
			Times(2)
		for _, obj := range objs {
			cli.EXPECT().DeleteObject(mock.Anything, obj.Key).Return(nil)
		}

		mgr := task.NewManager()
		require.NoError(t, startDelete(context.Background(), mgr, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"}))

		snap, err := mgr.Wait(context.Background(), "task-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
		require.NotNil(t, snap.Meter)
		assert.Equal(t, task.UnitObjects, snap.Meter.Unit)
		assert.Equal(t, int64(len(objs)), snap.Meter.Total)
		assert.Equal(t, int64(len(objs)), snap.Meter.Done)
		assert.True(t, snap.Meter.TotalExact)
	})

	t.Run("FailsWhenListingFails", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{}).Maybe()

		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(errorSeq(errors.New("connection closed"))).
			Times(2)

		mgr := task.NewManager()
		require.NoError(t, startDelete(context.Background(), mgr, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"}))

		snap, err := mgr.Wait(context.Background(), "task-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateFailed, snap.State)
		assert.ErrorContains(t, snap.Error, "connection closed")
	})

	t.Run("LocalStorageRemovesBackupDirAndDisappearsFromList", func(t *testing.T) {
		ctx := context.Background()
		root := t.TempDir()
		cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)

		for _, name := range []string{"backup_old", "backup_keep"} {
			backupDir := mpath.BackupDir(root, name)
			require.NoError(t, meta.Write(ctx, cli, backupDir, &backuppb.BackupInfo{
				Id:   "id-" + name,
				Name: name,
			}))
			for _, sub := range []string{"binlogs/insert_log/1/2/seg1", "binlogs/delta_log/1/2/seg2"} {
				require.NoError(t, storage.Write(ctx, cli, filepath.Join(backupDir, sub), []byte("payload")))
			}
		}

		var expectedFiles int64
		for _, iterErr := range cli.NewObjectIter(ctx, mpath.BackupDir(root, "backup_old"), true) {
			require.NoError(t, iterErr)
			expectedFiles++
		}
		require.Greater(t, expectedFiles, int64(2))

		mgr := task.NewManager()
		require.NoError(t, startDelete(ctx, mgr, cli, root,
			DeleteBackupRequest{TaskID: "task-local", BackupName: "backup_old"}))

		snap, err := mgr.Wait(ctx, "task-local")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
		require.NotNil(t, snap.Meter)
		assert.Equal(t, expectedFiles, snap.Meter.Done)
		assert.NoDirExists(t, filepath.Join(root, "backup_old"))
		assert.DirExists(t, filepath.Join(root, "backup_keep"))

		listUC := &ListBackups{cli: cli, rootPath: root}
		backups, err := listUC.Execute(ctx)
		require.NoError(t, err)
		require.Len(t, backups, 1)
		assert.Equal(t, "backup_keep", backups[0].Name)
	})

	t.Run("RefusesWhenMetaUnreadable", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)

		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/full_meta.json", false).
			Return(errorSeq(errors.New("stat denied")))

		mgr := task.NewManager()
		err := startDelete(context.Background(), mgr, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})

		assert.ErrorContains(t, err, "stat denied")
		_, err = mgr.Snapshot("task-1")
		assert.ErrorIs(t, err, task.ErrNotFound)
	})

	t.Run("RefusesDuplicateNameInFlight", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{}).Maybe()
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		mgr := task.NewManager()
		gate := make(chan struct{})
		defer close(gate)

		existingTree, err := task.NewTree(task.LeafFunc("backup1", func(context.Context) error {
			<-gate
			return nil
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("task-0", existingTree, task.WithExclusiveKey("backup:backup1")))

		err = startDelete(context.Background(), mgr, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})
		assert.ErrorIs(t, err, task.ErrConflict)
		assert.ErrorContains(t, err, "backup1")
	})
}

func TestPlanDelete(t *testing.T) {
	t.Run("BuildsTreeWithoutDeletingObjects", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{
			Provider: cfg.ProviderS3,
			Bucket:   "backup-bucket",
		}).Once()
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		tree, err := planDelete(context.Background(), cli, "root", "backup1")
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "delete", snap.Name)
		assert.Equal(t, task.KindLeaf, snap.Kind)
		assert.Equal(t, "prefix=s3://backup-bucket/root/backup1/", snap.Desc)
		assert.Equal(t, task.StatePending, snap.State)
	})

	t.Run("RefusesWhenMetaUnreadable", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/full_meta.json", false).
			Return(errorSeq(errors.New("stat denied")))

		tree, err := planDelete(context.Background(), cli, "root", "backup1")
		assert.Nil(t, tree)
		assert.ErrorContains(t, err, "stat denied")
	})
}
