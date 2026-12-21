package jobstate

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/collref"
)

func TestBackupTracker(t *testing.T) {
	t.Run("SnapshotIsDeadData", func(t *testing.T) {
		store := NewStore()
		tracker, err := store.AddBackupTask("task-1", "backup1")
		require.NoError(t, err)

		collRef := collref.New("db1", "coll1")
		coll := tracker.NewCollDMLTracker(collRef)

		var copied atomic.Int64
		coll.SetCopiedSource(copied.Load)

		before := tracker.Snapshot()
		coll.SetExecuting(100)
		copied.Store(40)

		// The snapshot taken before the writes still shows the old state:
		// readers hold a copy, not a view into the task.
		require.NotNil(t, before.Colls[collRef].DML)
		assert.Equal(t, BackupCollDMLStatePending, before.Colls[collRef].DML.State)
		assert.Zero(t, before.Colls[collRef].DML.CopiedSize)
	})

	t.Run("FailedJobDoesNotBlockRetry", func(t *testing.T) {
		store := NewStore()
		tracker, err := store.AddBackupTask("task-1", "backup1")
		require.NoError(t, err)
		tracker.SetFail(errors.New("boom"))

		_, err = store.AddBackupTask("task-2", "backup1")
		assert.NoError(t, err)
	})

	t.Run("HalvesSettleIndependently", func(t *testing.T) {
		store := NewStore()
		tracker, err := store.AddBackupTask("task-1", "backup1")
		require.NoError(t, err)

		collRef := collref.New("db1", "coll1")
		ddl := tracker.NewCollDDLTracker(collRef)
		dml := tracker.NewCollDMLTracker(collRef)

		// Both halves live on the same collection entry and move on their own:
		// the schema half can settle while the data half has not started.
		ddl.SetExecuting()
		ddl.SetSuccess()

		coll := tracker.Snapshot().Colls[collRef]
		require.NotNil(t, coll.DDL)
		require.NotNil(t, coll.DML)
		assert.Equal(t, BackupCollDDLStateSuccess, coll.DDL.State)
		assert.False(t, coll.DDL.EndTime.IsZero())
		assert.Equal(t, BackupCollDMLStatePending, coll.DML.State)

		dml.SetFail(errors.New("copy boom"))
		coll = tracker.Snapshot().Colls[collRef]
		assert.Equal(t, BackupCollDDLStateSuccess, coll.DDL.State)
		assert.Equal(t, BackupCollDMLStateFail, coll.DML.State)
	})

	t.Run("NewTrackerForSameHalfSharesTheNode", func(t *testing.T) {
		store := NewStore()
		tracker, err := store.AddBackupTask("task-1", "backup1")
		require.NoError(t, err)

		collRef := collref.New("db1", "coll1")
		first := tracker.NewCollDMLTracker(collRef)
		first.SetExecuting(100)

		// A second handle for the same half writes the same node:
		// nothing is re-registered and earlier writes are still visible.
		second := tracker.NewCollDMLTracker(collRef)
		second.SetCopiedSource(func() int64 { return 40 })

		status := tracker.Snapshot()
		require.Len(t, status.Colls, 1)
		coll := status.Colls[collRef]
		require.NotNil(t, coll.DML)
		assert.Equal(t, BackupCollDMLStateExecuting, coll.DML.State)
		assert.Equal(t, int64(100), coll.DML.TotalSize)
		assert.Equal(t, int64(40), coll.DML.CopiedSize)
	})

	t.Run("UnregisteredHalfStaysAbsent", func(t *testing.T) {
		store := NewStore()
		tracker, err := store.AddBackupTask("task-1", "backup1")
		require.NoError(t, err)

		// A meta_only job creates only schema halves: the data half is absent
		// from the snapshot, not pending.
		collRef := collref.New("db1", "coll1")
		tracker.NewCollDDLTracker(collRef).SetSuccess()

		coll := tracker.Snapshot().Colls[collRef]
		require.NotNil(t, coll.DDL)
		assert.Equal(t, BackupCollDDLStateSuccess, coll.DDL.State)
		assert.Nil(t, coll.DML)
	})

	t.Run("CopyStartSticksToFirstReport", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewStore()
			tracker, err := store.AddBackupTask("task-1", "backup1")
			require.NoError(t, err)

			collRef := collref.New("db1", "coll1")
			dml := tracker.NewCollDMLTracker(collRef)

			assert.True(t, tracker.Snapshot().Colls[collRef].DML.StartTime.IsZero())

			// The snapshot format reports its total repeatedly as the export job
			// discovers files; the start time must stay on the first report.
			dml.SetExecuting(100)
			first := tracker.Snapshot().Colls[collRef].DML.StartTime
			time.Sleep(time.Second)
			dml.SetExecuting(200)

			got := tracker.Snapshot().Colls[collRef].DML
			assert.Equal(t, first, got.StartTime)
			assert.Equal(t, int64(200), got.TotalSize)
		})
	})
}
