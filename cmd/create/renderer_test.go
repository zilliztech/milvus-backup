package create

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vbauerster/mpb/v8"

	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func newDiscardProgress(t *testing.T) *mpb.Progress {
	t.Helper()
	p := mpb.New(mpb.WithOutput(io.Discard))
	t.Cleanup(p.Shutdown)
	return p
}

// ddlOnly builds a collection snapshot with just a schema half (meta_only jobs).
func ddlOnly(state jobstate.BackupCollDDLState) jobstate.BackupCollStatus {
	return jobstate.BackupCollStatus{DDL: &jobstate.BackupCollDDLStatus{State: state}}
}

// bothHalves builds a collection snapshot with both halves in the given states.
func bothHalves(ddl jobstate.BackupCollDDLState, dml jobstate.BackupCollDMLState) jobstate.BackupCollStatus {
	return jobstate.BackupCollStatus{
		DDL: &jobstate.BackupCollDDLStatus{State: ddl},
		DML: &jobstate.BackupCollDMLStatus{State: dml},
	}
}

func TestBackupCollStageOf(t *testing.T) {
	cases := []struct {
		name string
		coll jobstate.BackupCollStatus
		want collStage
	}{
		{"MetaOnlySettlesOnSchemaAlone", ddlOnly(jobstate.BackupCollDDLStateSuccess), collStageSettled},
		{"MetaOnlyInFlightIsSchema", ddlOnly(jobstate.BackupCollDDLStateExecuting), collStageSchema},
		// Plans race both halves; while data is moving, that is what the collection is doing.
		{"DataStagesWinOverSchema", bothHalves(jobstate.BackupCollDDLStateExecuting, jobstate.BackupCollDMLStateExecuting), collStageCopying},
		{"DataDoneSchemaStillRunningIsSchema", bothHalves(jobstate.BackupCollDDLStateExecuting, jobstate.BackupCollDMLStateSuccess), collStageSchema},
		{"BothHalvesDoneIsSettled", bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateSuccess), collStageSettled},
		{"SchemaDoneDataQueuedIsDormant", bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStatePending), collStageDormant},
		{"FailOnDDLIsFailed", bothHalves(jobstate.BackupCollDDLStateFail, jobstate.BackupCollDMLStateExecuting), collStageFailed},
		{"FailOnDMLIsFailed", bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFail), collStageFailed},
		{"Flushing", bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFlushing), collStageFlushing},
		{"Listing", bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStatePrepare), collStageListing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, backupCollStageOf(tc.coll))
		})
	}
}

func TestBackupStageAndPhase(t *testing.T) {
	c1, c2 := collref.New("db1", "c1"), collref.New("db1", "c2")

	t.Run("StageDatabasePhase", func(t *testing.T) {
		assert.Equal(t, "database meta ", backupStage(jobstate.BackupStatus{State: jobstate.BackupStateDatabaseExecuting}))
	})
	t.Run("StageCollectionPhase", func(t *testing.T) {
		s := jobstate.BackupStatus{
			State: jobstate.BackupStateCollectionExecuting,
			Colls: map[collref.Name]jobstate.BackupCollStatus{
				c1: bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateExecuting),
			},
		}
		assert.Equal(t, "copying       ", backupStage(s))
	})

	phaseCases := []struct {
		name   string
		status jobstate.BackupStatus
		want   string
	}{
		{"EmptyPhase", jobstate.BackupStatus{State: jobstate.BackupStateCollectionExecuting}, "collections"},
		{"CopyingOutranksFlushing", jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			c1: bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFlushing),
			c2: bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateExecuting),
		}}, "copying"},
		{"AllSettledIsFinalizing", jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			c1: bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateSuccess),
			c2: ddlOnly(jobstate.BackupCollDDLStateSuccess),
		}}, "finalizing"},
		{"PendingOnlyIsCollections", jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			c1: bothHalves(jobstate.BackupCollDDLStatePending, jobstate.BackupCollDMLStatePending),
		}}, "collections"},
	}
	for _, tc := range phaseCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, backupCollPhase(tc.status))
		})
	}
}

func TestBackupCounters(t *testing.T) {
	t.Run("TotalBlankBeforeCollections", func(t *testing.T) {
		assert.Empty(t, backupTotalCounters(jobstate.BackupStatus{}))
	})
	t.Run("TotalCountsSettled", func(t *testing.T) {
		s := jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			collref.New("db1", "c1"): bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateSuccess),
			collref.New("db1", "c2"): ddlOnly(jobstate.BackupCollDDLStateSuccess),
			collref.New("db1", "c3"): bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateExecuting),
		}}
		assert.Equal(t, "2 / 3", backupTotalCounters(s))
	})

	collCases := []struct {
		name          string
		unit          jobstate.BackupUnit
		copied, total int64
		want          string
	}{
		{"BytesReadExact", jobstate.BackupUnitBytes, 512 << 20, 1 << 30, "512.00 MiB / 1.00 GiB"},
		{"FilesStayApproximate", jobstate.BackupUnitFiles, 120, 340, "120 / ~340 files"},
		{"CopiedClampedToTotal", jobstate.BackupUnitFiles, 341, 340, "340 / ~340 files"},
	}
	for _, tc := range collCases {
		t.Run(tc.name, func(t *testing.T) {
			dml := &jobstate.BackupCollDMLStatus{CopiedSize: tc.copied, TotalSize: tc.total}
			assert.Equal(t, tc.want, backupCollCounters(tc.unit, dml))
		})
	}
}

func TestBackupCollSpeed(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		unit    jobstate.BackupUnit
		elapsed time.Duration
		copied  int64
		want    string
	}{
		{"BlankBelowOnePerSecond", jobstate.BackupUnitBytes, 0, 0, ""},
		{"BytesRenderWithUnit", jobstate.BackupUnitBytes, 10 * time.Second, 15 << 20, "1.50 MiB/s"},
		{"FilesRenderAsCount", jobstate.BackupUnitFiles, 10 * time.Second, 120, "12 files/s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dml := &jobstate.BackupCollDMLStatus{StartTime: now.Add(-tc.elapsed), CopiedSize: tc.copied}
			assert.Equal(t, tc.want, backupCollSpeed(tc.unit, dml, now))
		})
	}
}

func TestBackupCollETA(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name          string
		copied, total int64
		want          string
	}{
		{"BlankWhenNothingCopied", 0, 1500, ""},
		{"BlankWhenTotalPassed", 1001, 1000, ""},
		{"CountsDownFromRate", 1000, 1500, "ETA 5s"}, // 100 B/s, 500 to go -> 5s
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dml := &jobstate.BackupCollDMLStatus{StartTime: now.Add(-10 * time.Second), TotalSize: tc.total, CopiedSize: tc.copied}
			assert.Equal(t, tc.want, backupCollETA(dml, now))
		})
	}
}

func TestBackupCollStatsLine(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	name := collref.New("db1", "c1")
	cases := []struct {
		name   string
		status jobstate.BackupStatus
		want   string
	}{
		{"BlankOutsideCopyPhase", jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			name: bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStatePrepare),
		}}, ""},
		{"BlankWithoutDataHalf", jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			name: ddlOnly(jobstate.BackupCollDDLStateExecuting),
		}}, ""},
		{"JoinsCountersSpeedETA", jobstate.BackupStatus{
			Unit: jobstate.BackupUnitBytes,
			Colls: map[collref.Name]jobstate.BackupCollStatus{
				name: {DML: &jobstate.BackupCollDMLStatus{State: jobstate.BackupCollDMLStateExecuting, StartTime: now.Add(-10 * time.Second), CopiedSize: 15 << 20, TotalSize: 30 << 20}},
			},
		}, "15.00 MiB / 30.00 MiB 1.50 MiB/s ETA 10s"},
		{"MissingCollectionReadsBlank", jobstate.BackupStatus{}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, backupCollStatsLine(tc.status, name, now))
		})
	}
}

func TestFitName(t *testing.T) {
	cases := []struct {
		name  string
		in    string
		width int
		want  string
	}{
		{"PadsShortName", "db1.c1", 12, "db1.c1      "},
		{"TruncatesLongName", "db1.verylongcollection", 12, "db1.verylon…"},
		{"KeepsExactFit", "db1.coll", 8, "db1.coll"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, fitName(tc.in, tc.width))
		})
	}
}

func TestReconcileBackupCollBars(t *testing.T) {
	t.Run("CapsShownBars", func(t *testing.T) {
		p := newDiscardProgress(t)
		bars := make(map[collref.Name]*mpb.Bar)
		status := jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			collref.New("db1", "c1"): bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFlushing),
			collref.New("db1", "c2"): bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFlushing),
			collref.New("db1", "c3"): bothHalves(jobstate.BackupCollDDLStateSuccess, jobstate.BackupCollDMLStateFlushing),
		}}
		latest := &atomic.Value{}
		latest.Store(status)

		reconcileBackupCollBars(p, latest, bars, status, 2)
		assert.Len(t, bars, 2)
		// The cap keeps the sorted head, so the shown set is stable across ticks.
		reconcileBackupCollBars(p, latest, bars, status, 2)
		assert.Len(t, bars, 2)
		assert.Contains(t, bars, collref.New("db1", "c1"))
		assert.Contains(t, bars, collref.New("db1", "c2"))
	})

	t.Run("DormantAndSettledBarsLeave", func(t *testing.T) {
		p := newDiscardProgress(t)
		bars := make(map[collref.Name]*mpb.Bar)
		c1 := collref.New("db1", "c1")
		status := jobstate.BackupStatus{Colls: map[collref.Name]jobstate.BackupCollStatus{
			c1: ddlOnly(jobstate.BackupCollDDLStateExecuting),
		}}
		latest := &atomic.Value{}
		latest.Store(status)
		reconcileBackupCollBars(p, latest, bars, status, 4)
		require.Len(t, bars, 1)

		status.Colls[c1] = ddlOnly(jobstate.BackupCollDDLStateSuccess)
		reconcileBackupCollBars(p, latest, bars, status, 4)
		assert.Empty(t, bars)
	})
}

func TestRenderBackup(t *testing.T) {
	type outcome struct {
		status jobstate.BackupStatus
		err    error
	}

	t.Run("SuccessSettlesFromSnapshots", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, err := store.AddBackupTask("t1", "backup1")
			require.NoError(t, err)
			tracker.SetDatabaseExecuting()

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderBackup(context.Background(), p, store, "t1", time.Millisecond, 4)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetCollectionExecuting(jobstate.BackupUnitBytes)
			collRef := collref.New("db1", "coll1")
			ddl := tracker.NewCollDDLTracker(collRef)
			dml := tracker.NewCollDMLTracker(collRef)
			ddl.SetExecuting()
			dml.SetFlushing()
			dml.SetPrepare()
			dml.SetExecuting(1 << 20)
			time.Sleep(time.Millisecond)
			synctest.Wait()

			ddl.SetSuccess()
			dml.AddCopiedSize(1 << 20)
			dml.SetSuccess()
			tracker.SetSuccess()

			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.BackupStateSuccess, got.status.State)
			assert.Equal(t, collStageSettled, backupCollStageOf(got.status.Colls[collRef]))
		})
	})

	t.Run("FailureCarriesMessage", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, err := store.AddBackupTask("t2", "backup1")
			require.NoError(t, err)
			tracker.SetDatabaseExecuting()

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderBackup(context.Background(), p, store, "t2", time.Millisecond, 4)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetFail(errors.New("boom"))
			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.BackupStateFail, got.status.State)
			assert.Equal(t, "boom", got.status.ErrorMessage)

			// A task already failed before the first poll settles without creating bars.
			early, err := store.AddBackupTask("t3", "backup2")
			require.NoError(t, err)
			early.SetFail(errors.New("early boom"))

			status, err := renderBackup(context.Background(), p, store, "t3", time.Millisecond, 4)
			require.NoError(t, err)
			assert.Equal(t, jobstate.BackupStateFail, status.State)
			assert.Equal(t, "early boom", status.ErrorMessage)
		})
	})

	t.Run("UnknownTaskID", func(t *testing.T) {
		_, err := renderBackup(context.Background(), newDiscardProgress(t), jobstate.NewStore(), "nope", time.Millisecond, 4)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("ContextCancelAborts", func(t *testing.T) {
		store := jobstate.NewStore()
		tracker, err := store.AddBackupTask("t4", "backup1")
		require.NoError(t, err)
		tracker.SetDatabaseExecuting()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = renderBackup(ctx, newDiscardProgress(t), store, "t4", time.Millisecond, 4)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

// mpb only renders frames when auto-refresh is on (a terminal output implies
// it); with a plain buffer output and no auto-refresh nothing is ever
// written, which is exactly how a 0x0 pty swallowed every frame in the wild.
func TestRenderBackupEmitsFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := jobstate.NewStore()
		tracker, err := store.AddBackupTask("frames", "backup1")
		require.NoError(t, err)

		var buf bytes.Buffer
		p := mpb.New(mpb.WithOutput(&buf), mpb.WithAutoRefresh())

		result := make(chan error, 1)
		go func() {
			_, err := renderBackup(context.Background(), p, store, "frames", 20*time.Millisecond, 4)
			result <- err
		}()

		tracker.SetDatabaseExecuting()
		tracker.SetCollectionExecuting(jobstate.BackupUnitBytes)
		collRef := collref.New("db1", "coll1")
		ddl := tracker.NewCollDDLTracker(collRef)
		dml := tracker.NewCollDMLTracker(collRef)
		ddl.SetExecuting()
		dml.SetPrepare()
		time.Sleep(50 * time.Millisecond)
		dml.SetExecuting(100 << 20)
		for range 10 {
			dml.AddCopiedSize(10 << 20)
			time.Sleep(30 * time.Millisecond)
		}
		ddl.SetSuccess()
		dml.SetSuccess()
		tracker.SetSuccess()

		err = <-result
		// The render goroutine keeps writing to buf until the container shuts
		// down, so Shutdown must precede any read of buf and bubble return.
		p.Shutdown()
		require.NoError(t, err)

		assert.Contains(t, buf.String(), "db1.coll1")
		assert.Contains(t, buf.String(), "copying")
		assert.Contains(t, buf.String(), "MiB/s ETA")
	})
}
