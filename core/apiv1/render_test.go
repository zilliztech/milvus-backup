package apiv1

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestNewRestoreCollTaskResp(t *testing.T) {
	now := time.Now()
	collRef := collref.New("db1", "coll1")
	coll := jobstate.RestoreCollStatus{
		StartTime: now,
		TotalSize: 100,
		DDL:       &jobstate.RestoreDDLStatus{State: jobstate.RestoreDDLSuccess, EndTime: now},
	}

	res := NewRestoreCollTaskResp(collRef, coll)
	assert.Equal(t, backuppb.RestoreTaskStateCode_SUCCESS, res.StateCode)
	assert.Empty(t, res.ErrorMessage)
	assert.Equal(t, now.Unix(), res.StartTime)
	assert.Equal(t, now.Unix(), res.EndTime)
	assert.Equal(t, int32(100), res.Progress)
	assert.Equal(t, "db1", res.TargetDbName)
	assert.Equal(t, "coll1", res.TargetCollectionName)
}

func TestNewRestoreTaskResp(t *testing.T) {
	now := time.Now()

	status := jobstate.RestoreStatus{
		ID:           "id1",
		State:        jobstate.RestoreStateExecuting,
		ErrorMessage: "error message",
		StartTime:    now,
		EndTime:      now,
		Colls: map[collref.Name]jobstate.RestoreCollStatus{
			collref.New("db1", "coll1"): {StartTime: now},
		},
	}

	res := NewRestoreTaskResp(status)
	assert.Equal(t, "id1", res.Id)
	assert.Equal(t, backuppb.RestoreTaskStateCode_EXECUTING, res.StateCode)
	assert.Equal(t, "error message", res.ErrorMessage)
	assert.Equal(t, now.Unix(), res.StartTime)
	assert.Equal(t, now.Unix(), res.EndTime)
	// the collection has no halves and no size, so the percent floors at 1
	assert.Equal(t, int32(1), res.Progress)

	require.Len(t, res.CollectionRestoreTasks, 1)
	assert.Equal(t, backuppb.RestoreTaskStateCode_INITIAL, res.CollectionRestoreTasks[0].StateCode)
}

func TestRestoreResponseEnableResume(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		response := NewRestoreTaskResp(jobstate.RestoreStatus{State: jobstate.RestoreStateSuccess, EnableResume: enabled})
		data, err := json.Marshal(response)
		require.NoError(t, err)
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &fields))
		if enabled {
			assert.Equal(t, "true", string(fields["enableResume"]))
		} else {
			assert.NotContains(t, fields, "enableResume")
		}
	}
}

// The collection's state is derived from its halves: nothing has started is
// initial, a failed half fails it, every present half settled succeeds it,
// and anything else is in flight.
func TestRestoreCollState(t *testing.T) {
	t.Run("NoHalvesIsInitial", func(t *testing.T) {
		state, _, endTime := restoreCollState(jobstate.RestoreCollStatus{})
		assert.Equal(t, jobstate.RestoreStateInitial, state)
		assert.True(t, endTime.IsZero())
	})

	t.Run("DDLOnlySettles", func(t *testing.T) {
		end := time.Unix(1, 0)
		state, _, endTime := restoreCollState(jobstate.RestoreCollStatus{
			DDL: &jobstate.RestoreDDLStatus{State: jobstate.RestoreDDLSuccess, EndTime: end},
		})
		assert.Equal(t, jobstate.RestoreStateSuccess, state)
		assert.Equal(t, end, endTime)
	})

	t.Run("OneJobInFlight", func(t *testing.T) {
		state, _, endTime := restoreCollState(jobstate.RestoreCollStatus{
			Jobs: []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning, Progress: 40}},
		})
		assert.Equal(t, jobstate.RestoreStateExecuting, state)
		assert.True(t, endTime.IsZero())
	})

	t.Run("DDLFailWinsOverJobFailure", func(t *testing.T) {
		state, errMessage, _ := restoreCollState(jobstate.RestoreCollStatus{
			DDL:  &jobstate.RestoreDDLStatus{State: jobstate.RestoreDDLFail, ErrorMessage: "ddl failed"},
			Jobs: []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobFailed, ErrorMessage: "job failed"}},
		})
		assert.Equal(t, jobstate.RestoreStateFail, state)
		assert.Equal(t, "ddl failed", errMessage)
	})

	t.Run("JobFailFailsCollection", func(t *testing.T) {
		end := time.Unix(2, 0)
		state, errMessage, endTime := restoreCollState(jobstate.RestoreCollStatus{
			DDL: &jobstate.RestoreDDLStatus{State: jobstate.RestoreDDLSuccess},
			Jobs: []jobstate.RestoreJobStatus{
				{State: jobstate.RestoreJobCompleted},
				{State: jobstate.RestoreJobFailed, ErrorMessage: assert.AnError.Error(), EndTime: end},
			},
		})
		assert.Equal(t, jobstate.RestoreStateFail, state)
		assert.Equal(t, assert.AnError.Error(), errMessage)
		assert.Equal(t, end, endTime)
	})
}

func TestRestoreCollProgress(t *testing.T) {
	t.Run("WeightedByJobSize", func(t *testing.T) {
		coll := jobstate.RestoreCollStatus{
			TotalSize: 100,
			Jobs: []jobstate.RestoreJobStatus{
				{State: jobstate.RestoreJobRunning, Size: 10, Progress: 100},
				{State: jobstate.RestoreJobRunning, Size: 20, Progress: 50},
				{State: jobstate.RestoreJobRunning, Size: 30, Progress: 0},
			},
		}

		assert.Equal(t, int32(20), restoreCollProgress(coll))
	})

	t.Run("CompletedCountsFull", func(t *testing.T) {
		coll := jobstate.RestoreCollStatus{
			TotalSize: 100,
			Jobs: []jobstate.RestoreJobStatus{
				// the last polled ratio does not matter once the job completed
				{State: jobstate.RestoreJobCompleted, Size: 50, Progress: 30},
				{State: jobstate.RestoreJobPending, Size: 50},
			},
		}

		assert.Equal(t, int32(50), restoreCollProgress(coll))
	})

	t.Run("ZeroTotalSize", func(t *testing.T) {
		coll := jobstate.RestoreCollStatus{
			Jobs: []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning}},
		}

		assert.Equal(t, int32(1), restoreCollProgress(coll))
	})

	t.Run("ZeroRestoredSizeStillReportsOne", func(t *testing.T) {
		coll := jobstate.RestoreCollStatus{
			TotalSize: 100,
			Jobs:      []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning, Size: 10}},
		}

		assert.Equal(t, int32(1), restoreCollProgress(coll))
	})
}

func TestRestoreProgress(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		assert.Equal(t, int32(100), restoreProgress(jobstate.RestoreStatus{State: jobstate.RestoreStateSuccess}))
	})

	t.Run("WeightedCollections", func(t *testing.T) {
		status := jobstate.RestoreStatus{
			State: jobstate.RestoreStateExecuting,
			Colls: map[collref.Name]jobstate.RestoreCollStatus{
				collref.New("db1", "coll1"): {
					TotalSize: 10,
					Jobs:      []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning, Size: 10, Progress: 100}},
				},
				collref.New("db1", "coll2"): {
					TotalSize: 20,
					Jobs:      []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning, Size: 20, Progress: 50}},
				},
				collref.New("db1", "coll3"): {
					TotalSize: 30,
					Jobs:      []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning, Size: 30, Progress: 0}},
				},
			},
		}

		// each collection's job is its whole size, so the collection percents
		// are 100, 50 and 1 (the floor), weighting to (10+10+0)/60
		assert.Equal(t, int32(33), restoreProgress(status))
	})

	t.Run("NoCollectionsReportsOne", func(t *testing.T) {
		assert.Equal(t, int32(1), restoreProgress(jobstate.RestoreStatus{State: jobstate.RestoreStateExecuting}))
	})
}

func TestBackupStateToPB(t *testing.T) {
	assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_INITIAL, backupStateToPB(task.StatePending))
	assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_EXECUTING, backupStateToPB(task.StateRunning))
	assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_SUCCESS, backupStateToPB(task.StateSucceeded))
	assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_FAIL, backupStateToPB(task.StateFailed))
	assert.Equal(t, backuppb.BackupTaskStateCode_BACKUP_FAIL, backupStateToPB(task.StateCanceled))
}

// The progress mapping is the v1 wire's historical contract; these cases pin
// the numbers projected from labeled task tree snapshots.
func TestBackupCollProgress(t *testing.T) {
	t.Run("DDLHalfOnly", func(t *testing.T) {
		assert.Equal(t, int32(1), backupCollProgress(&backupCollSnapshot{ddl: &task.NodeSnapshot{State: task.StatePending}}, false, false))
		assert.Equal(t, int32(5), backupCollProgress(&backupCollSnapshot{ddl: &task.NodeSnapshot{State: task.StateRunning}}, false, false))
		assert.Equal(t, int32(100), backupCollProgress(&backupCollSnapshot{ddl: &task.NodeSnapshot{State: task.StateSucceeded}}, false, false))
		assert.Equal(t, int32(0), backupCollProgress(&backupCollSnapshot{ddl: &task.NodeSnapshot{State: task.StateFailed}}, false, false))
	})

	t.Run("DMLHalfDrives", func(t *testing.T) {
		assert.Equal(t, int32(10), backupCollProgress(&backupCollSnapshot{dml: &task.NodeSnapshot{State: task.StatePending}}, false, false))
		assert.Equal(t, int32(12), backupCollProgress(&backupCollSnapshot{dml: &task.NodeSnapshot{State: task.StatePending}}, true, false))
		assert.Equal(t, int32(12), backupCollProgress(&backupCollSnapshot{
			flush: &task.NodeSnapshot{State: task.StateRunning},
			dml:   &task.NodeSnapshot{State: task.StatePending},
		}, false, false))
		assert.Equal(t, int32(15), backupCollProgress(&backupCollSnapshot{dml: &task.NodeSnapshot{State: task.StateRunning}}, false, false))
		assert.Equal(t, int32(100), backupCollProgress(&backupCollSnapshot{dml: &task.NodeSnapshot{State: task.StateSucceeded}}, false, false))
		assert.Equal(t, int32(0), backupCollProgress(&backupCollSnapshot{dml: &task.NodeSnapshot{State: task.StateFailed}}, false, false))
	})

	t.Run("FailOnEitherHalfZeroes", func(t *testing.T) {
		assert.Equal(t, int32(0), backupCollProgress(&backupCollSnapshot{
			ddl: &task.NodeSnapshot{State: task.StateFailed},
			dml: &task.NodeSnapshot{State: task.StatePending},
		}, false, false))
		assert.Equal(t, int32(0), backupCollProgress(&backupCollSnapshot{
			ddl: &task.NodeSnapshot{State: task.StateSucceeded},
			dml: &task.NodeSnapshot{State: task.StateFailed},
		}, false, false))
		assert.Equal(t, int32(0), backupCollProgress(&backupCollSnapshot{
			dml: &task.NodeSnapshot{State: task.StatePending},
		}, false, true))
	})

	t.Run("MappedCopyProgress", func(t *testing.T) {
		dmlMeter := func(done, total int64, exact bool) *backupCollSnapshot {
			return &backupCollSnapshot{
				dml: &task.NodeSnapshot{
					State: task.StateRunning,
					Meter: &task.Meter{Unit: task.UnitBytes, Done: done, Total: total, TotalExact: exact},
				},
			}
		}
		assert.Equal(t, int32(15), backupCollProgress(dmlMeter(0, 100, true), false, false))
		assert.Equal(t, int32(57), backupCollProgress(dmlMeter(50, 100, true), false, false))
		assert.Equal(t, int32(100), backupCollProgress(dmlMeter(100, 100, true), false, false))
		assert.Equal(t, int32(15), backupCollProgress(dmlMeter(0, 0, true), false, false))
		assert.Equal(t, int32(15), backupCollProgress(dmlMeter(50, 100, false), false, false))
	})
}

func TestBackupProgress(t *testing.T) {
	t.Run("LifecyclePhases", func(t *testing.T) {
		assert.Equal(t, int32(1), backupProgress(task.NodeSnapshot{State: task.StatePending}))
		assert.Equal(t, int32(100), backupProgress(task.NodeSnapshot{State: task.StateSucceeded}))
		assert.Equal(t, int32(0), backupProgress(task.NodeSnapshot{State: task.StateFailed}))

		// Setup running while databases still pending stays at 1.
		assert.Equal(t, int32(1), backupProgress(task.NodeSnapshot{
			State: task.StateRunning,
			Children: []task.NodeSnapshot{
				{Name: "init-clients", State: task.StateRunning},
				{Name: "databases", State: task.StatePending, Labels: task.Labels{backup.LabelPhase: backup.PhaseDatabase}},
			},
		}))

		// Databases executing reports 5.
		assert.Equal(t, int32(5), backupProgress(task.NodeSnapshot{
			State: task.StateRunning,
			Children: []task.NodeSnapshot{
				{Name: "databases", State: task.StateRunning, Labels: task.Labels{backup.LabelPhase: backup.PhaseDatabase}},
				{Name: "collections", State: task.StatePending, Labels: task.Labels{backup.LabelPhase: backup.PhaseCollection}},
			},
		}))

		// Collection executing with zero collections (e.g., empty BulkFlush) reports 5.
		assert.Equal(t, int32(5), backupProgress(task.NodeSnapshot{
			State: task.StateRunning,
			Children: []task.NodeSnapshot{
				{Name: "collections", State: task.StateRunning, Labels: task.Labels{backup.LabelPhase: backup.PhaseCollection}},
			},
		}))
	})

	t.Run("AveragesCollectionsOntoFiveToHundred", func(t *testing.T) {
		snap := task.NodeSnapshot{
			State: task.StateRunning,
			Children: []task.NodeSnapshot{
				{
					Name:   "collections",
					State:  task.StateRunning,
					Labels: task.Labels{backup.LabelPhase: backup.PhaseCollection},
					Children: []task.NodeSnapshot{
						{
							Name:   "coll:db1.coll1",
							State:  task.StateRunning,
							Labels: task.Labels{backup.LabelColl: "db1.coll1", backup.LabelPhase: backup.PhaseDML},
							Meter:  &task.Meter{Unit: task.UnitBytes, Done: 50, Total: 100, TotalExact: true},
						},
						{
							Name:   "coll:db1.coll2",
							State:  task.StateSucceeded,
							Labels: task.Labels{backup.LabelColl: "db1.coll2", backup.LabelPhase: backup.PhaseDML},
						},
					},
				},
			},
		}

		// (57 + 100) / 2 * 0.95 + 5 = 79
		assert.Equal(t, int32(79), backupProgress(snap))
	})
}
