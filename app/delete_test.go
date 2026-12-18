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
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/tasktree"
)

func TestDeleteJobRun(t *testing.T) {
	t.Run("DeletesEveryObjectUnderTheBackupDir", func(t *testing.T) {
		cli := storage.NewMockClient(t)

		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		objs := []storage.ObjectAttr{
			{Key: "root/backup1/meta/full_meta.json", Length: 10},
			{Key: "root/backup1/data/1.parquet", Length: 100},
			{Key: "root/backup1/data/2.parquet", Length: 200},
		}
		// The prefix is listed twice concurrently: once by the counting
		// lister, once by the delete itself.
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(storage.NewMockObjectIterator(objs)).
			Times(2)
		for _, obj := range objs {
			cli.EXPECT().DeleteObject(mock.Anything, obj.Key).Return(nil)
		}

		store := jobstate.NewStore()
		job, err := newDeleteJob(context.Background(), store, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})
		require.NoError(t, err)

		// Run is fire-and-forget; the outcome is read back through Wait.
		job.Run(context.Background())
		status, err := job.Wait(context.Background())
		require.NoError(t, err)
		assert.Equal(t, jobstate.DeleteStateSuccess, status.State)
		assert.Equal(t, tasktree.UnitObjects, status.Meter.Unit)
		assert.Equal(t, int64(len(objs)), status.Meter.Total)
		assert.Equal(t, int64(len(objs)), status.Meter.Done)
		assert.True(t, status.Meter.TotalExact)
		assert.True(t, status.Terminal())
	})

	t.Run("FailsWhenListingFails", func(t *testing.T) {
		cli := storage.NewMockClient(t)

		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})
		// Both the lister's and the delete's listing fail; either one failing
		// must fail the whole job.
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/", true).
			Return(errorSeq(errors.New("connection closed"))).
			Times(2)

		store := jobstate.NewStore()
		job, err := newDeleteJob(context.Background(), store, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})
		require.NoError(t, err)

		job.Run(context.Background())
		status, err := job.Wait(context.Background())
		require.NoError(t, err)
		assert.Equal(t, jobstate.DeleteStateFail, status.State)
		assert.Contains(t, status.ErrorMessage, "connection closed")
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

		store := jobstate.NewStore()
		job, err := newDeleteJob(ctx, store, cli, root,
			DeleteBackupRequest{TaskID: "task-local", BackupName: "backup_old"})
		require.NoError(t, err)

		job.Run(ctx)
		status, err := job.Wait(ctx)
		require.NoError(t, err)
		assert.Equal(t, jobstate.DeleteStateSuccess, status.State)
		assert.Equal(t, expectedFiles, status.Meter.Done)
		assert.NoDirExists(t, filepath.Join(root, "backup_old"))
		assert.DirExists(t, filepath.Join(root, "backup_keep"))

		// Listing backups afterwards must only see the surviving backup.
		listUC := &ListBackups{cli: cli, rootPath: root}
		backups, err := listUC.Execute(ctx)
		require.NoError(t, err)
		require.Len(t, backups, 1)
		assert.Equal(t, "backup_keep", backups[0].Name)
	})
}

func TestDeleteJobWait(t *testing.T) {
	t.Run("StopsWhenContextCanceled", func(t *testing.T) {
		job := &DeleteJob{done: make(chan struct{})}

		// The job never runs, so only the context can release the wait.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := job.Wait(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestNewDeleteJob(t *testing.T) {
	t.Run("RefusesWhenMetaUnreadable", func(t *testing.T) {
		cli := storage.NewMockClient(t)

		// The meta exist check fails, so the job is never registered; an
		// unexpected DeleteObject call would fail the mock.
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/full_meta.json", false).
			Return(errorSeq(errors.New("stat denied")))

		store := jobstate.NewStore()
		_, err := newDeleteJob(context.Background(), store, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})

		assert.ErrorContains(t, err, "stat denied")
		_, err = store.GetDeleteTask("task-1")
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("RefusesDuplicateNameInFlight", func(t *testing.T) {
		cli := storage.NewMockClient(t)
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		store := jobstate.NewStore()
		existingTree, err := tasktree.New(tasktree.LeafFunc("delete", func(context.Context) error {
			return nil
		}))
		require.NoError(t, err)
		require.NoError(t, store.AddDeleteTask("task-0", "backup1", existingTree))

		// The name already has a delete in flight, so registration refuses
		// the job before anything is deleted.
		_, err = newDeleteJob(context.Background(), store, cli, "root",
			DeleteBackupRequest{TaskID: "task-1", BackupName: "backup1"})
		assert.ErrorContains(t, err, "backup1")
	})
}
